//! Replicated sqlite DBs are represented as protobuf "manifest"
//! metadata that refer to content-addressed chunks by fingerprint.
use std::fs::File;
use std::sync::Arc;

use tracing::instrument;
use umash::Fingerprint;
use uuid::Uuid;

use crate::chain_error;
use crate::drop_result;
use crate::fresh_error;
use crate::fresh_warn;
use crate::loader::Chunk;
use crate::loader::Loader;
use crate::replication_target::ReplicationTarget;
use crate::result::Result;
use crate::unzstd::try_to_unzstd;
use crate::warn_from_os;

/// Size limit for manifests after decompression.
///
/// Even a 1TB database fits its manifest in slightly more than 256 MB
/// (2**28 bytes), so this ought to be large enough.
const MANIFEST_SIZE_LIMIT: usize = 3usize << 27;

/// A umash fingerprint.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Fprint {
    #[prost(fixed64, tag = "1")]
    pub major: u64,
    #[prost(fixed64, tag = "2")]
    pub minor: u64,
}

impl From<Fingerprint> for Fprint {
    fn from(fp: Fingerprint) -> Fprint {
        (&fp).into()
    }
}

impl From<&Fingerprint> for Fprint {
    fn from(fp: &Fingerprint) -> Fprint {
        Fprint {
            major: fp.hash(),
            minor: fp.secondary(),
        }
    }
}

impl From<Fprint> for Fingerprint {
    fn from(fp: Fprint) -> Fingerprint {
        Fingerprint::new(fp.major, fp.minor)
    }
}

impl From<&Fprint> for Fingerprint {
    fn from(fp: &Fprint) -> Fingerprint {
        Fingerprint::new(fp.major, fp.minor)
    }
}

/// A `BundledChunk` is sent with a manifest, instead of indirecting
/// through a content-addressed chunk store.
///
/// Readers may assume bundled data matches the list of chunk
/// fingerprints in the `Manifest`.  They do not have to handle
/// internally inconsistent `BundledChunk`s nor disagreements
/// between `BundledChunk`s and the rest of the manifest.
///
/// In other words, bundling chunks with a manifest isn't merely a
/// best-effort optimisation: incorrect metadata (`chunk_index` and
/// `chunk_offset` in particular) can lead to an invalid snapshot.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct BundledChunk {
    // The bundled chunk is expected to match this index in the
    // manifest's list of chunk fingerprints.
    #[prost(uint64, tag = "1")]
    pub chunk_index: u64,

    // The bundled chunk should be at that byte offset in the
    // manifest's snapshot.
    #[prost(uint64, tag = "2")]
    pub chunk_offset: u64,

    // The chunk's data has this fingerprint.
    #[prost(message, tag = "3")]
    pub chunk_fprint: Option<Fprint>,

    // And the chunk consists of these bytes.
    #[prost(bytes, tag = "15")]
    pub chunk_data: Vec<u8>,
}

/// `prost::Message` is implemented by hand for `ManifestV1`, rather
/// than derived; see the impl below for why.
#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub struct ManifestV1 {
    // The fingerprint for the file's 100-byte sqlite header.  There
    // may be some rare collisions over long time periods (> 4 billion
    // transactions), or when the file is deleted and re-created, but
    // it's fast to compute.
    // Wire: message, tag = 1
    pub header_fprint: Option<Fprint>,

    // A pseudo-unique id for the snapshotted version of the file.
    // This id is as good as possible at detecting potential changes
    // or divergences, at the expense of sometimes claiming that two
    // snapshots or a snapshot and a db file differ when they are
    // actually identical.
    //
    // If this field is missing (empty), the snapshot must not be
    // considered identical to anything.
    // Wire: bytes, tag = 2
    pub version_id: Vec<u8>,

    // The fingerprint for the file's list of chunk fingerprints, as
    // little-endian (major, minor) bytes.  Collisions are
    // astronomically unlikely.
    // Wire: message, tag = 3
    pub contents_fprint: Option<Fprint>,

    // The total length of the file, in bytes.
    // Wire: uint64, tag = 5
    pub len: u64,

    // The ctime of the file.  This information is advisory;
    // in particular, there is no guarantee that the field
    // is populated (non-zero) nor that it grows monotonically.
    // Wire: int64, tag = 6
    pub ctime: i64,

    // The fractional part of the file's ctime.
    // Wire: sfixed32, tag = 7
    pub ctime_ns: i32,

    // The fingerprint for the base array of bytes in `chunks`.
    // Chunks has the correct length, but must be xor-ed with the
    // little-endian contents of the data in `base_chunks_fprint` in
    // order to find the real data.
    //
    // The base chunk, if provided, must consist of an even number of
    // u64 words, in little endian.  Its length is otherwise
    // arbitrary.  When shorter than the `chunks` array in the
    // manifest, the base chunk is implicitly zero-padded (i.e, extra
    // values in `chunks` are left untouched).  When the base chunk
    // instead has more values than the `chunks` array, these extra
    // u64 words are instead ignored.
    //
    // When generated by `Manifest::decode_and_validate`, any base
    // chunk is always applied and this field is `None`.
    // Wire: message, tag = 8
    pub base_chunks_fprint: Option<Fprint>,

    // Program and version that generated this manifest.
    // Wire: bytes, tag = 9
    pub generated_by: Vec<u8>,

    // The fingerprints for each chunk as pairs of u64.  The first
    // chunk has fingerprint `chunks[0], chunks[1]`, the second
    // `chunks[2], chunks[3]`, etc.
    //
    // When generated by `Manifest::decode_and_validate`, this
    // list of chunks always has `base_chunks_fprint` applied.
    //
    // If a base chunk has been applied to the `chunks` vector,
    // `base_chunks_fprint` should always be populated; it's best to
    // do so just before serialising the manifest.
    // Wire: fixed64, repeated, tag = 15
    pub chunks: Vec<u64>,

    // The list of chunks bundled with this manifest.  When we have
    // such a chunk, we don't look for it in the content-addressed
    // store, and we can't assume the corresponding chunk exists in
    // the content-addressed store.
    // Wire: message, repeated, tag = 16
    pub bundled_chunks: Vec<BundledChunk>,
}

/// Field number of `ManifestV1::chunks`.
const MANIFEST_V1_CHUNKS_TAG: u32 = 15;

/// Encodes and decodes exactly what `#[derive(prost::Message)]` would
/// for the field attributes documented on `ManifestV1` -- same bytes
/// out, same values in -- except that the `chunks` list is copied in
/// bulk rather than one word at a time.
///
/// `chunks` is the bulk of every manifest: 16 bytes per 64KB of
/// database, so millions of words for a large file, encoded and
/// decoded on every write transaction.  prost 0.9 handles a packed
/// `fixed64` field element by element, through a bounds-checked
/// `Buf` read or write and a `Vec::push` per word, without reserving
/// capacity first.  But a packed `fixed64` field is nothing more than
/// a length-delimited run of little-endian words, so we can move it
/// with a slice copy, and reserve its exact size up front.
///
/// Wire compatibility is pinned by tests against the derived
/// implementation (`legacy_wire_compat`): we accept everything it
/// accepts, including an unpacked `chunks` field and a packed one
/// split across several records, and produce the same bytes.
impl prost::Message for ManifestV1 {
    fn encode_raw<B>(&self, buf: &mut B)
    where
        B: prost::bytes::BufMut,
    {
        use prost::encoding::*;

        if let Some(msg) = &self.header_fprint {
            message::encode(1, msg, buf);
        }
        if !self.version_id.is_empty() {
            bytes::encode(2, &self.version_id, buf);
        }
        if let Some(msg) = &self.contents_fprint {
            message::encode(3, msg, buf);
        }
        if self.len != 0 {
            uint64::encode(5, &self.len, buf);
        }
        if self.ctime != 0 {
            int64::encode(6, &self.ctime, buf);
        }
        if self.ctime_ns != 0 {
            sfixed32::encode(7, &self.ctime_ns, buf);
        }
        if let Some(msg) = &self.base_chunks_fprint {
            message::encode(8, msg, buf);
        }
        if !self.generated_by.is_empty() {
            bytes::encode(9, &self.generated_by, buf);
        }
        encode_packed_words(MANIFEST_V1_CHUNKS_TAG, &self.chunks, buf);
        message::encode_repeated(16, &self.bundled_chunks, buf);
    }

    fn merge_field<B>(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut B,
        ctx: prost::encoding::DecodeContext,
    ) -> std::result::Result<(), prost::DecodeError>
    where
        B: prost::bytes::Buf,
    {
        use prost::encoding::*;

        const STRUCT_NAME: &str = "ManifestV1";
        let (result, field) = match tag {
            1 => (
                message::merge(
                    wire_type,
                    self.header_fprint.get_or_insert_with(Default::default),
                    buf,
                    ctx,
                ),
                "header_fprint",
            ),
            2 => (
                bytes::merge(wire_type, &mut self.version_id, buf, ctx),
                "version_id",
            ),
            3 => (
                message::merge(
                    wire_type,
                    self.contents_fprint.get_or_insert_with(Default::default),
                    buf,
                    ctx,
                ),
                "contents_fprint",
            ),
            5 => (uint64::merge(wire_type, &mut self.len, buf, ctx), "len"),
            6 => (int64::merge(wire_type, &mut self.ctime, buf, ctx), "ctime"),
            7 => (
                sfixed32::merge(wire_type, &mut self.ctime_ns, buf, ctx),
                "ctime_ns",
            ),
            8 => (
                message::merge(
                    wire_type,
                    self.base_chunks_fprint.get_or_insert_with(Default::default),
                    buf,
                    ctx,
                ),
                "base_chunks_fprint",
            ),
            9 => (
                bytes::merge(wire_type, &mut self.generated_by, buf, ctx),
                "generated_by",
            ),
            MANIFEST_V1_CHUNKS_TAG => (
                if wire_type == WireType::LengthDelimited {
                    merge_packed_words(&mut self.chunks, buf)
                } else {
                    // An unpacked word: rare enough to leave to prost.
                    fixed64::merge_repeated(wire_type, &mut self.chunks, buf, ctx)
                },
                "chunks",
            ),
            16 => (
                message::merge_repeated(wire_type, &mut self.bundled_chunks, buf, ctx),
                "bundled_chunks",
            ),
            _ => return skip_field(wire_type, tag, buf, ctx),
        };

        result.map_err(|mut error| {
            error.push(STRUCT_NAME, field);
            error
        })
    }

    fn encoded_len(&self) -> usize {
        use prost::encoding::*;

        self.header_fprint
            .as_ref()
            .map_or(0, |msg| message::encoded_len(1, msg))
            + if self.version_id.is_empty() {
                0
            } else {
                bytes::encoded_len(2, &self.version_id)
            }
            + self
                .contents_fprint
                .as_ref()
                .map_or(0, |msg| message::encoded_len(3, msg))
            + if self.len == 0 {
                0
            } else {
                uint64::encoded_len(5, &self.len)
            }
            + if self.ctime == 0 {
                0
            } else {
                int64::encoded_len(6, &self.ctime)
            }
            + if self.ctime_ns == 0 {
                0
            } else {
                sfixed32::encoded_len(7, &self.ctime_ns)
            }
            + self
                .base_chunks_fprint
                .as_ref()
                .map_or(0, |msg| message::encoded_len(8, msg))
            + if self.generated_by.is_empty() {
                0
            } else {
                bytes::encoded_len(9, &self.generated_by)
            }
            + fixed64::encoded_len_packed(MANIFEST_V1_CHUNKS_TAG, &self.chunks)
            + message::encoded_len_repeated(16, &self.bundled_chunks)
    }

    // Field by field, as the derive does, so the buffers keep their
    // capacity.
    fn clear(&mut self) {
        self.header_fprint = None;
        self.version_id.clear();
        self.contents_fprint = None;
        self.len = 0;
        self.ctime = 0;
        self.ctime_ns = 0;
        self.base_chunks_fprint = None;
        self.generated_by.clear();
        self.chunks.clear();
        self.bundled_chunks.clear();
    }
}

/// Writes `words` as a packed `fixed64` field, exactly as
/// `prost::encoding::fixed64::encode_packed` does, in one copy.
fn encode_packed_words<B: prost::bytes::BufMut>(tag: u32, words: &[u64], buf: &mut B) {
    use prost::encoding::*;

    if words.is_empty() {
        return;
    }

    encode_key(tag, WireType::LengthDelimited, buf);
    encode_varint(std::mem::size_of_val(words) as u64, buf);

    if cfg!(target_endian = "little") {
        // Safe: any `u64` slice can be viewed as its bytes, and on a
        // little-endian target those are already the wire encoding.
        let bytes = unsafe {
            std::slice::from_raw_parts(words.as_ptr() as *const u8, std::mem::size_of_val(words))
        };
        buf.put_slice(bytes);
    } else {
        for word in words {
            buf.put_u64_le(*word);
        }
    }
}

/// Appends the words of one packed `fixed64` record (its length
/// prefix still unread in `buf`) to `words`.
///
/// Appends rather than replaces, because a packed repeated field may
/// legally be split over several records, which a decoder must
/// concatenate.  Rejects the same inputs `fixed64::merge_repeated`
/// does: a length past the end of `buf`, and one that isn't a whole
/// number of words.
fn merge_packed_words<B: prost::bytes::Buf>(
    words: &mut Vec<u64>,
    buf: &mut B,
) -> std::result::Result<(), prost::DecodeError> {
    use std::convert::TryInto;

    const WORD: usize = std::mem::size_of::<u64>();

    let len = prost::encoding::decode_varint(buf)?;
    if len > buf.remaining() as u64 {
        return Err(prost::DecodeError::new("buffer underflow"));
    }

    let mut left = len as usize;
    if left % WORD != 0 {
        // prost rejects this too, as "delimited length exceeded" or
        // "buffer underflow" depending on what follows the record;
        // the text is not part of the contract.
        return Err(prost::DecodeError::new("delimited length exceeded"));
    }

    words.reserve(left / WORD);
    while left > 0 {
        let contiguous = buf.chunk();
        let take = contiguous.len().min(left) / WORD * WORD;

        if take == 0 {
            // A word straddles two of `buf`'s segments.
            words.push(buf.get_u64_le());
            left -= WORD;
            continue;
        }

        words.extend(
            contiguous[..take]
                .chunks_exact(WORD)
                // Safe to unwrap: we get slices of exactly 8 bytes.
                .map(|word| u64::from_le_bytes(word.try_into().unwrap())),
        );
        buf.advance(take);
        left -= take;
    }

    Ok(())
}

/// When deserialising a `Manifest`, it usually makes sense to use
/// `Manifest::decode_and_validate` and not the prost-derived
/// `Manifest::decode`: the former checks for important invariants.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Manifest {
    #[prost(message, tag = "1")]
    pub v1: Option<ManifestV1>,
    // If we ever have a field #5 in this toplevel `Manifest` message,
    // it must not be a varint: that could result in protobuf bytes
    // that match the zstd magic header (whose first byte is 0x28).
    //
    // In fact, we might want to consider marking 5 as reserved, or
    // guarantee we'll always zstd-compress manifest blob contents.
}

/// Returns the `generator_version` byte string for this build.
pub(crate) fn generator_version_bytes() -> Vec<u8> {
    format!(
        "{}-v{}",
        option_env!("CARGO_CRATE_NAME").unwrap_or("Verneuil?"),
        option_env!("CARGO_PKG_VERSION").unwrap_or("UnknownVersion")
    )
    .into_bytes()
}

impl Manifest {
    /// Attempts to decode the protobuf bytes in `buf`, potentially
    /// after zstd-decompression, and rejects clearly invalid data.
    ///
    /// Uses the `targets` to fetch the base chunk if any is defined
    /// in the return `Manifest`.  If there is such a chunk, it will
    /// be fetched and applied to the return value.  The returned
    /// manifest never has a `base_chunks_fprint`.
    ///
    /// When `targets` is `None`, it defaults to the globally configured
    /// target list.
    ///
    /// If the original `Manifest` had defined a `base_chunks_fprint`,
    /// the corresponding fingerprint and chunk bytes will be returned
    /// in the second return value.
    pub fn decode_and_validate(
        buf: &[u8],
        cache_builder: kismet_cache::CacheBuilder,
        targets: Option<&[ReplicationTarget]>,
        description: impl std::fmt::Debug,
    ) -> Result<(Manifest, Option<Arc<Chunk>>)> {
        use prost::Message;
        use std::convert::TryInto;

        let try_parse = |buf: &[u8]| -> Result<Manifest> {
            Manifest::decode(buf)
                .map_err(|e| chain_error!(e, "failed to parse proto manifest", ?description))
        };

        let mut manifest = match try_to_unzstd(buf, MANIFEST_SIZE_LIMIT) {
            None => try_parse(buf)?,
            Some(Err(e)) => {
                if let Ok(manifest) = try_parse(buf) {
                    manifest
                } else {
                    return Err(chain_error!(e, "failed to unzstd manifest", ?description));
                }
            }
            Some(Ok(decoded)) => try_parse(&decoded)?,
        };

        let mut base_chunk = None;

        let v1 = match &mut manifest.v1 {
            Some(v1) => v1,
            None => return Err(fresh_error!("v1 format not found", ?manifest)),
        };

        if v1.contents_fprint.is_none() {
            return Err(fresh_error!("missing contents_fprint", ?manifest));
        }

        if v1.header_fprint.is_none() {
            return Err(fresh_error!("missing header_fprint", ?manifest));
        }

        if let Some(base_fprint) = v1
            .base_chunks_fprint
            .as_ref()
            .map(Into::<Fingerprint>::into)
        {
            let default_targets;

            let targets = if let Some(targets) = targets {
                targets
            } else {
                default_targets = crate::replication_target::get_default_replication_targets();
                &default_targets.replication_targets
            };
            let loader = Loader::new(cache_builder, targets)?;

            let chunk = if let Some(chunk) = loader.fetch_chunk(base_fprint)? {
                chunk
            } else {
                return Err(fresh_error!("base fprint chunk not found", ?manifest));
            };

            // The base chunk should represent an array of
            // fingerprints, and fingerprints span 16 bytes each.
            if chunk.payload().len() % 16 != 0 {
                return Err(fresh_error!(
                    "base fprint chunk has invalid size",
                    size = chunk.payload().len(),
                    ?manifest
                ));
            }

            let base_words = chunk
                .payload()
                .chunks_exact(std::mem::size_of::<u64>())
                // Safe to unwrap: we get slices of exactly 8 bytes.
                .map(|s| u64::from_le_bytes(s.try_into().unwrap()));

            // `base_words` may contain an arbitrary number of
            // little-endian u64 words: it's implicitly zero-padded if
            // too short, and extra words are ignored.
            for (word, base) in v1.chunks.iter_mut().zip(base_words) {
                *word ^= base;
            }

            v1.base_chunks_fprint = None;
            base_chunk = Some(chunk);
        }

        // Check the chunk fingerprints: their fingerprint must match, and
        // there must be an even number of u64s (two per fingerprint).
        if Some(fingerprint_v1_chunk_list(&v1.chunks).into()) != v1.contents_fprint
            || (v1.chunks.len() % 2) != 0
        {
            return Err(fresh_error!("invalid chunk list", ?manifest));
        }

        // The manifest's `base_chunks_fprint` should be empty (and
        // applied) before we return the decoded manifest.
        {
            let base_chunks = || manifest.v1.as_ref()?.base_chunks_fprint.as_ref();

            assert_eq!(base_chunks(), None);
        }

        Ok((manifest, base_chunk))
    }
}

/// Computes the `header_fprint` for a sqlite database.  The 100-byte header
/// <https://www.sqlite.org/fileformat.html#:~:text=1.3.%20the%20database%20header>
/// includes a "file change counter" field at offset 24; that field is updated
/// as part of every transaction commit . Fingerprinting the first 100 bytes
/// of a sqlite database should thus give us something that reliably changes
/// whenever the file's contents are modified.
#[instrument]
pub(crate) fn fingerprint_sqlite_header(file: &File) -> Option<Fingerprint> {
    use std::os::unix::fs::FileExt;

    const HEADER_SIZE: usize = 100;

    lazy_static::lazy_static! {
        static ref HEADER_PARAMS: umash::Params = umash::Params::derive(0, b"verneuil sqlite header params");
    }

    let mut buf = [0u8; HEADER_SIZE];
    match file.read_exact_at(&mut buf, 0) {
        Err(error) => {
            // Don't whine if we're trying to fingerprint a fresh
            // empty db file.
            if let Ok(meta) = file.metadata() {
                if meta.len() == 0 {
                    return None;
                }
            }

            tracing::info!(%error, "failed to read sqlite header");
            None
        }
        Ok(_) => Some(HEADER_PARAMS.fingerprinter(0).write(&buf).digest()),
    }
}

lazy_static::lazy_static! {
    static ref XATTR_NAME: std::ffi::CString = std::ffi::CString::new("user.verneuil.version_id").expect("should be a valid cstr");
}

const XATTR_MAX_VALUE_SIZE: usize = 128;

/// Finds the unique id for a sqlite database file.  If possible, we
/// use the verneuil xattr; if the filesystem does not support xattrs,
/// we make do with ctime and the sqlite header fingerprint.
///
/// The fingerprint may be provided by passing it as `fprint_or`; if
/// that argument is `None`, the fingerprint will be computed lazily.
///
/// An empty return value means we failed to extract a version id, and
/// must assume nothing matches.
#[instrument]
pub(crate) fn extract_version_id(
    file: &File,
    mut fprint_or: Option<Fingerprint>,
    // Pass in a mutable buffer to enable reuse: this code touches
    // operations that are timing sensitive for sqlite's tests.
    mut buf: Vec<u8>,
) -> Vec<u8> {
    use std::os::unix::io::AsRawFd;

    extern "C" {
        fn verneuil__getxattr(fd: i32, name: *const i8, buf: *mut u8, bufsz: usize) -> isize;
    }

    buf.resize(XATTR_MAX_VALUE_SIZE, 0u8);

    #[cfg(feature = "no_xattr")]
    let ret = -1;
    #[cfg(not(feature = "no_xattr"))]
    let ret = unsafe {
        verneuil__getxattr(
            file.as_raw_fd(),
            XATTR_NAME.as_ptr() as *const _,
            buf.as_mut_ptr(),
            buf.len(),
        )
    };

    // xattrs work, but we can't get one.  Assume the worst.
    if ret == 0 {
        use std::time::Duration;

        #[cfg(target_os = "linux")]
        const ENODATA: i32 = 61;

        #[cfg(not(target_os = "linux"))]
        const ENODATA: i32 = 0;

        /// Determines if `file` was definitely created recently (less
        /// than two seconds ago).  If so returns the file's age.
        ///
        /// Otherwise (the file is old or we couldn't find its age),
        /// returns `None`.
        fn file_is_recent(file: &File) -> Option<Duration> {
            const MAX_AGE: Duration = Duration::from_secs(2);

            let age = file.metadata().ok()?.created().ok()?.elapsed().ok()?;
            if age < MAX_AGE {
                Some(age)
            } else {
                None
            }
        }

        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::NotFound
            && error.raw_os_error() != Some(0)
            && error.raw_os_error() != Some(ENODATA)
        {
            if let Some(age) = file_is_recent(file) {
                tracing::debug!(
                    ?error,
                    ?age,
                    "failed to read version xattr on newly-created file"
                );
            } else {
                tracing::warn!(?error, "failed to read version xattr");
            }
        }

        buf.clear();
        return buf;
    }

    // Otherwise, take what we can get.
    buf.resize(ret.max(0) as usize, 0u8);

    if fprint_or.is_none() {
        fprint_or = fingerprint_sqlite_header(file);

        // If we don't have an xattr and we also don't have a header
        // fprint, we don't want to *only* rely on ctime, even if
        // enabled: it's too lossy.  Instead return an empty version
        // id, which will be treated as different from every version
        // id, including other empty ones.
        if buf.is_empty() && fprint_or.is_none() {
            return buf;
        }
    }

    // Add a high resolution ctime if we can find it.  Unfortunately,
    // while the interface goes down to nanoseconds, reality is much
    // coarser, so the ctime by itself cannot suffice.
    #[cfg(feature = "mix_ctime_in_version_id")]
    match file.metadata() {
        Ok(meta) => {
            use std::os::unix::fs::MetadataExt;

            buf.extend(&meta.ctime().to_le_bytes());
            buf.extend(&meta.ctime_nsec().to_le_bytes());
        }
        Err(error) => tracing::error!(%error, "failed to read file metadata"),
    }

    // Finally, always append the sqlite fingerprint.  This way we
    // never do worse at change tracking than by using the
    // fingerprint.
    if let Some(fprint) = fprint_or {
        buf.extend(&fprint.hash[0].to_le_bytes());
        buf.extend(&fprint.hash[1].to_le_bytes());
    }

    buf
}

/// Updates the version id for `file`.
///
/// Updates the file's xattr when possible, otherwise no-ops: code
/// that reads the version id always combines it with the file's ctime
/// and sqlite header, which can mostly be trusted to change whenever
/// sqlite writes to the file.
#[instrument(err)]
pub(crate) fn update_version_id(file: &File, cached_uuid: Option<Uuid>) -> Result<()> {
    use std::os::unix::io::AsRawFd;
    use uuid::adapter::Hyphenated;

    extern "C" {
        fn verneuil__setxattr(fd: i32, name: *const i8, buf: *const u8, bufsz: usize) -> isize;
    }

    // We serialise UUIDs with the low-level interface to minimise
    // performance overhead: some sqlite tests flake when this is too
    // slow.
    //
    // We store a human-readable string because people expect
    // to be able to list file attributes at the command line,
    // and binary noise isn't very friendly.
    let mut buf = [0u8; Hyphenated::LENGTH];
    let tag = cached_uuid
        .unwrap_or_else(Uuid::new_v4)
        .to_hyphenated()
        .encode_lower(&mut buf);

    #[cfg(feature = "no_xattr")]
    let ret = 1;
    #[cfg(not(feature = "no_xattr"))]
    let ret = unsafe {
        verneuil__setxattr(
            file.as_raw_fd(),
            XATTR_NAME.as_ptr() as *const _,
            tag.as_ptr(),
            tag.len(),
        )
    };

    if ret >= 0 {
        Ok(())
    } else {
        Err(warn_from_os!("failed to update version xattr"))
    }
}

/// Erases the version id on `file`.  Change `Tracker`s will have to
/// rebuild the replication state from scratch.
#[instrument(err)]
pub(crate) fn clear_version_id(file: &File) -> Result<()> {
    use std::os::unix::io::AsRawFd;

    extern "C" {
        fn verneuil__setxattr(fd: i32, name: *const i8, buf: *const u8, bufsz: usize) -> isize;
        fn verneuil__touch(fd: i32) -> i32;
    }

    if unsafe { verneuil__touch(file.as_raw_fd()) } < 0 {
        let _ = warn_from_os!("failed to touch file");
    }

    let ret = unsafe {
        verneuil__setxattr(
            file.as_raw_fd(),
            XATTR_NAME.as_ptr() as *const _,
            [].as_ptr(),
            0,
        )
    };
    let result = if ret >= 0 {
        Ok(())
    } else {
        Err(warn_from_os!("failed to clear version xattr"))
    };

    // An fsync failure really means badness.  In theory, the only way
    // to recover is to abort the process.
    drop_result!(file.sync_all(),
                 e => chain_error!(e, "failed to fsync updated version id"));

    result
}

lazy_static::lazy_static! {
    static ref CHUNK_PARAMS: umash::Params = umash::Params::derive(0, b"verneuil db chunk params");
}

/// Computes the fingerprint for a chunk of sqlite db file.
pub(crate) fn fingerprint_file_chunk(bytes: &[u8]) -> Fingerprint {
    CHUNK_PARAMS.fingerprinter(0).write(bytes).digest()
}

/// Computes the first half of the fingerprint for a chunk of sqlite db file.
pub(crate) fn hash_file_chunk(bytes: &[u8]) -> u64 {
    CHUNK_PARAMS.hasher(0).write(bytes).digest()
}

/// Computes the `contents_fprint` for a given `chunks` array of u64.
/// We assume the `chunks` array was generated by extracting the
/// first (major) and second (minor) hash of each fingerprint in order;
/// each is converted to little-endian bytes, and the
/// result is fingerprinted.
pub(crate) fn fingerprint_v1_chunk_list(chunks: &[u64]) -> Fingerprint {
    lazy_static::lazy_static! {
    // Manifest files used to be called "directory" files.
        static ref MANIFEST_PARAMS: umash::Params = umash::Params::derive(0, b"verneuil db directory params");
    }

    let mut fingerprinter = MANIFEST_PARAMS.fingerprinter(0);

    if cfg!(target_endian = "little") {
        let slice = unsafe {
            std::slice::from_raw_parts(chunks.as_ptr() as *const u8, std::mem::size_of_val(chunks))
        };

        return fingerprinter.write(slice).digest();
    }

    let mut bytes = Vec::with_capacity(chunks.len() * 8);

    for word in chunks {
        bytes.extend(&word.to_le_bytes());
    }

    fingerprinter.write(&bytes).digest()
}

/// Returns the header Fingerprint and ctime stored in the manifest
/// proto at `path`, or `(None, UNIX_EPOCH)` if there is no such file.
pub(crate) fn parse_manifest_info(
    path: &std::path::Path,
) -> Result<(Option<Fingerprint>, std::time::SystemTime)> {
    use prost::Message;
    use std::time::SystemTime;

    match std::fs::read(path) {
        Ok(contents) => {
            let manifest = Manifest::decode(&*contents)
                .map_err(|e| chain_error!(e, "failed to parse proto manifest", ?path))?;
            if let Some(v1) = manifest.v1 {
                Ok((
                    v1.header_fprint.map(Into::into),
                    SystemTime::UNIX_EPOCH
                        + std::time::Duration::new(v1.ctime as u64, v1.ctime_ns as u32),
                ))
            } else {
                Ok((None, SystemTime::UNIX_EPOCH))
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((None, SystemTime::UNIX_EPOCH)),
        Err(e) => Err(chain_error!(e, "failed to open manifest proto file", ?path)),
    }
}

/// Returns the list of chunks in `manifest`.
pub(crate) fn extract_manifest_chunks(manifest: &Manifest) -> Result<Vec<Fingerprint>> {
    let v1 = if let Some(v1) = &manifest.v1 {
        v1
    } else {
        return Err(fresh_warn!("manifest proto v1 not found", ?manifest));
    };

    let mut ret = Vec::with_capacity(v1.chunks.len() / 2);
    for i in 0..v1.chunks.len() / 2 {
        ret.push(Fingerprint::new(v1.chunks[2 * i], v1.chunks[2 * i + 1]));
    }

    Ok(ret)
}

pub(crate) fn extract_manifest_len(manifest: &Manifest) -> Result<u64> {
    if let Some(v1) = &manifest.v1 {
        Ok(v1.len)
    } else {
        Err(fresh_warn!("invalid manifest proto v1", ?manifest))
    }
}

/// Returns the list of chunks in the manifest proto at `Path`, along
/// with the `base_chunks_fprint` if any, or an empty list if there is
/// no such file.
///
/// All fingerprints in the list of chunks that may be satisfied by
/// the bundled chunks are replaced with `substitute_bundled_fprints`.
#[instrument]
pub(crate) fn parse_manifest_chunks(
    path: &std::path::Path,
    replication_targets: &[ReplicationTarget],
    substitute_for_bundled_fprints: Fingerprint,
) -> Result<(Vec<Fingerprint>, Option<Arc<Chunk>>)> {
    match std::fs::read(path) {
        Ok(contents) => {
            let (manifest, base_or) = Manifest::decode_and_validate(
                &contents,
                Default::default(),
                Some(replication_targets),
                path,
            )?;
            let mut chunks = extract_manifest_chunks(&manifest)?;

            // Overwrite bundled chunks with the substitution fprint.
            if let Some(v1) = manifest.v1.as_ref() {
                for bundled in v1.bundled_chunks.iter() {
                    if let Some(fprint) = bundled.chunk_fprint.as_ref() {
                        if bundled.chunk_index < chunks.len() as u64 {
                            let index = bundled.chunk_index as usize;

                            if chunks[index] == fprint.into() {
                                chunks[index] = substitute_for_bundled_fprints;
                            }
                        }
                    }
                }
            }

            Ok((chunks, base_or))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((Vec::new(), None)),
        Err(e) => Err(chain_error!(e, "failed to open manifest proto file", ?path)),
    }
}

#[test]
fn check_fingerprint_v1_reference() {
    // The parameters are part of the wire format, and should never change for v1.
    assert_eq!(
        fingerprint_v1_chunk_list(&[1, 516]),
        Fingerprint::new(7575684803259252638, 13253811199699765610)
    );
}

/// The chunk fingerprint / hash are part of the wire format, and
/// should not change (for v1, at least).
#[test]
fn check_chunk_fingerprint() {
    let zeros = vec![0u8; 1usize << 16];

    assert_eq!(
        fingerprint_file_chunk(&zeros),
        Fingerprint::new(8155395758008617606, 2728302605148947890)
    );

    assert_eq!(hash_file_chunk(&zeros), 8155395758008617606);
}

/// Make sure prost can serialise and deserialise empty `Fprint`
/// protos.
#[test]
fn test_fprint_default() {
    use prost::Message;

    let defaults = Fprint { major: 0, minor: 0 };

    let empty: &[u8] = b"";
    let decoded = Fprint::decode(empty).expect("empty Fprint should parse");
    assert_eq!(decoded, defaults);

    let mut encoded = Vec::new();
    defaults
        .encode(&mut encoded)
        .expect("default Fprint should serialise");
    assert_eq!(encoded, b"");
}

/// Make sure prost can serialise and deserialise empty `BundledChunk`
/// protos.
#[test]
fn test_bundled_chunk_default() {
    use prost::Message;

    let defaults = BundledChunk {
        chunk_index: 0,
        chunk_offset: 0,
        chunk_fprint: None,
        chunk_data: vec![],
    };

    let empty: &[u8] = b"";
    let decoded = BundledChunk::decode(empty).expect("empty BundledChunk should parse");
    assert_eq!(decoded, defaults);

    let mut encoded = Vec::new();
    defaults
        .encode(&mut encoded)
        .expect("default BundledChunk should serialise");
    assert_eq!(encoded, b"");
}

/// Make sure prost can serialise and deserialise empty `ManifestV1`
/// protos.
#[test]
fn test_manifest_v1_default() {
    use prost::Message;

    let defaults = ManifestV1 {
        header_fprint: None,
        version_id: vec![],
        contents_fprint: None,
        len: 0,
        ctime: 0,
        ctime_ns: 0,
        base_chunks_fprint: None,
        generated_by: vec![],
        chunks: vec![],
        bundled_chunks: vec![],
    };

    let empty: &[u8] = b"";
    let decoded = ManifestV1::decode(empty).expect("empty ManifestV1 should parse");
    assert_eq!(decoded, defaults);

    let mut encoded = Vec::new();
    defaults
        .encode(&mut encoded)
        .expect("default ManifestV1 should serialise");
    assert_eq!(encoded, b"");
}

/// Make sure prost can serialise and deserialise empty `Manifest`
/// protos.
#[test]
fn test_manifest_default() {
    use prost::Message;

    let defaults = Manifest { v1: None };

    let empty: &[u8] = b"";
    let decoded = Manifest::decode(empty).expect("empty Manifest should parse");
    assert_eq!(decoded, defaults);

    let mut encoded = Vec::new();
    defaults
        .encode(&mut encoded)
        .expect("default Manifest should serialise");
    assert_eq!(encoded, b"");
}

/// Make sure we can set/get xattrs.
#[cfg(not(feature = "no_xattr"))]
#[test]
fn test_xattr() {
    use std::os::unix::io::AsRawFd;
    use std::path::PathBuf;
    use test_dir::{DirBuilder, FileType, TestDir};
    use uuid::adapter::Hyphenated;

    extern "C" {
        fn verneuil__getxattr(fd: i32, name: *const i8, buf: *mut u8, bufsz: usize) -> isize;
        fn verneuil__setxattr(fd: i32, name: *const i8, buf: *const u8, bufsz: usize) -> isize;
    }

    let temp = TestDir::temp().create("empty", FileType::EmptyFile);

    let path: PathBuf = temp.path("empty");
    let file = File::open(&path).expect("should be able to open file");

    let mut buf = vec![0; XATTR_MAX_VALUE_SIZE];
    let initial_ret = unsafe {
        verneuil__getxattr(
            file.as_raw_fd(),
            XATTR_NAME.as_ptr() as *const _,
            buf.as_mut_ptr(),
            buf.len(),
        )
    };

    // This initial read should be empty.
    assert_eq!(initial_ret, 0);

    let mut wbuf = [0u8; Hyphenated::LENGTH];

    let write_ret = {
        let tag = Uuid::new_v4().to_hyphenated().encode_lower(&mut wbuf);
        unsafe {
            verneuil__setxattr(
                file.as_raw_fd(),
                XATTR_NAME.as_ptr() as *const _,
                tag.as_ptr(),
                tag.len(),
            )
        }
    };

    assert_eq!(write_ret, 0);

    let final_ret = unsafe {
        verneuil__getxattr(
            file.as_raw_fd(),
            XATTR_NAME.as_ptr() as *const _,
            buf.as_mut_ptr(),
            buf.len(),
        )
    };

    assert_eq!(final_ret, Hyphenated::LENGTH as isize);
    buf.resize(final_ret as usize, 0u8);
    assert_eq!(buf, wbuf);

    // Clear the xattr.
    clear_version_id(&file).expect("clear_version_id should suceed.");

    let cleared_ret = unsafe {
        verneuil__getxattr(
            file.as_raw_fd(),
            XATTR_NAME.as_ptr() as *const _,
            buf.as_mut_ptr(),
            buf.len(),
        )
    };

    // This read should now be empty.
    assert_eq!(cleared_ret, 0);
}

/// Exercise update_version_id / extract_version_id
#[cfg(not(feature = "no_xattr"))]
#[test]
fn test_version_id() {
    use std::path::PathBuf;
    use test_dir::{DirBuilder, FileType, TestDir};
    use uuid::adapter::Hyphenated;

    let temp = TestDir::temp().create("empty", FileType::EmptyFile);

    let path: PathBuf = temp.path("empty");
    let file = File::open(&path).expect("should be able to open file");

    // Empty xattr, shouldn't have a version.
    let initial_version = extract_version_id(&file, None, Vec::new());
    assert_eq!(initial_version, Vec::<u8>::new());

    let uuid = Uuid::new_v4();
    update_version_id(&file, Some(uuid)).expect("update_version_id should succeed");

    let mut ebuf = [0u8; Hyphenated::LENGTH];
    let expected = uuid.to_hyphenated().encode_lower(&mut ebuf);

    let actual = extract_version_id(&file, None, Vec::new());
    println!("expected: {:?}", expected.as_bytes());
    println!("  actual: {:?}", actual);
    assert!(actual.starts_with(expected.as_bytes()));
}

/// Pins the hand-written `prost::Message` for `ManifestV1` to what
/// `#[derive(prost::Message)]` does with the same fields.
#[cfg(test)]
mod legacy_wire_compat {
    use super::*;
    use prost::Message;

    /// `ManifestV1` exactly as it was declared when prost derived its
    /// encoding: the reference implementation.
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    struct LegacyManifestV1 {
        #[prost(message, tag = "1")]
        header_fprint: Option<Fprint>,
        #[prost(bytes, tag = "2")]
        version_id: Vec<u8>,
        #[prost(message, tag = "3")]
        contents_fprint: Option<Fprint>,
        #[prost(uint64, tag = "5")]
        len: u64,
        #[prost(int64, tag = "6")]
        ctime: i64,
        #[prost(sfixed32, tag = "7")]
        ctime_ns: i32,
        #[prost(message, tag = "8")]
        base_chunks_fprint: Option<Fprint>,
        #[prost(bytes, tag = "9")]
        generated_by: Vec<u8>,
        #[prost(fixed64, repeated, tag = "15")]
        chunks: Vec<u64>,
        #[prost(message, repeated, tag = "16")]
        bundled_chunks: Vec<BundledChunk>,
    }

    /// The same, with `chunks` written one word per record.
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    struct UnpackedChunks {
        #[prost(fixed64, repeated, packed = "false", tag = "15")]
        chunks: Vec<u64>,
    }

    fn to_legacy(v1: &ManifestV1) -> LegacyManifestV1 {
        LegacyManifestV1 {
            header_fprint: v1.header_fprint.clone(),
            version_id: v1.version_id.clone(),
            contents_fprint: v1.contents_fprint.clone(),
            len: v1.len,
            ctime: v1.ctime,
            ctime_ns: v1.ctime_ns,
            base_chunks_fprint: v1.base_chunks_fprint.clone(),
            generated_by: v1.generated_by.clone(),
            chunks: v1.chunks.clone(),
            bundled_chunks: v1.bundled_chunks.clone(),
        }
    }

    /// A deterministic spread of manifests: every field set and unset,
    /// edge values, and chunk lists from empty to large.
    fn samples() -> Vec<ManifestV1> {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };

        let mut ret = vec![ManifestV1::default()];
        for (i, &n) in [0usize, 1, 2, 3, 15, 16, 1000, 100_003].iter().enumerate() {
            let on = |bit: usize| (i >> bit) & 1 == 1 || i == 7;
            ret.push(ManifestV1 {
                header_fprint: on(0).then(|| Fprint {
                    major: next(),
                    minor: next(),
                }),
                version_id: if on(1) { vec![0xab; 16] } else { vec![] },
                contents_fprint: Some(Fprint {
                    major: next(),
                    minor: 0,
                }),
                len: if on(2) { u64::MAX } else { (n as u64) << 16 },
                ctime: if on(0) { -1 } else { i64::MAX },
                ctime_ns: if on(1) { i32::MIN } else { 999_999_999 },
                base_chunks_fprint: on(2).then(|| Fprint {
                    major: 0,
                    minor: next(),
                }),
                generated_by: generator_version_bytes(),
                chunks: (0..n)
                    .map(|k| if k % 3 == 0 { 0 } else { next() })
                    .collect(),
                bundled_chunks: (0..(i % 3))
                    .map(|k| BundledChunk {
                        chunk_index: k as u64,
                        chunk_offset: (k as u64) << 16,
                        chunk_fprint: Some(Fprint {
                            major: next(),
                            minor: next(),
                        }),
                        chunk_data: vec![k as u8; 100 * k],
                    })
                    .collect(),
            });
        }

        ret
    }

    #[test]
    fn encodes_the_same_bytes_as_the_derived_impl() {
        for v1 in samples() {
            let ours = v1.encode_to_vec();
            assert_eq!(
                ours,
                to_legacy(&v1).encode_to_vec(),
                "{:?}",
                v1.chunks.len()
            );
            assert_eq!(ours.len(), v1.encoded_len());

            // And nested in a `Manifest`, as published.
            let manifest = Manifest { v1: Some(v1) };
            assert_eq!(manifest.encode_to_vec().len(), manifest.encoded_len());
        }
    }

    #[test]
    fn decodes_what_the_derived_impl_encodes() {
        for v1 in samples() {
            let bytes = to_legacy(&v1).encode_to_vec();
            assert_eq!(ManifestV1::decode(&bytes[..]).unwrap(), v1);
        }
    }

    /// A newer writer may add fields; older readers must skip them, as
    /// the derived implementation does, whatever their wire type and
    /// wherever they appear -- before, between, or after the chunk
    /// list.
    #[test]
    fn skips_unknown_fields_like_the_derived_impl() {
        let v1 = &samples()[6];
        let known = v1.encode_to_vec();

        // Unknown fields of every wire type: tag 4 varint, tag 10
        // length-delimited, tag 11 64-bit, tag 12 32-bit.
        let unknown: Vec<u8> = vec![
            4 << 3,
            0x96,
            0x01,
            (10 << 3) | 2,
            3,
            b'x',
            b'y',
            b'z',
            (11 << 3) | 1,
            1,
            2,
            3,
            4,
            5,
            6,
            7,
            8,
            (12 << 3) | 5,
            1,
            2,
            3,
            4,
        ];

        // Fields may appear in any order, so prepend, append, and
        // splice the unknown ones into the middle of the known ones.
        let mut middle = unknown.clone();
        middle.extend(&known);
        middle.extend(&unknown);
        let mut spliced = known.clone();
        spliced.extend(&unknown);
        spliced.extend(&known);

        for bytes in [middle, spliced] {
            let legacy = LegacyManifestV1::decode(&bytes[..]).expect("legacy must decode");
            let ours = ManifestV1::decode(&bytes[..]).expect("ours must decode");
            assert_eq!(to_legacy(&ours), legacy);
        }
    }

    /// A message field that appears twice is merged, field by field,
    /// not replaced; and errors say which field they came from.
    #[test]
    fn merges_and_reports_errors_like_the_derived_impl() {
        let first = ManifestV1 {
            header_fprint: Some(Fprint { major: 1, minor: 0 }),
            ..Default::default()
        }
        .encode_to_vec();
        let second = ManifestV1 {
            header_fprint: Some(Fprint { major: 0, minor: 2 }),
            ..Default::default()
        }
        .encode_to_vec();
        let mut both = first;
        both.extend(&second);

        let ours = ManifestV1::decode(&both[..]).expect("must decode");
        assert_eq!(ours.header_fprint, Some(Fprint { major: 1, minor: 2 }));
        assert_eq!(
            to_legacy(&ours),
            LegacyManifestV1::decode(&both[..]).expect("must decode")
        );

        // A ragged chunk list: both name the struct and the field.
        let ragged = [(15 << 3) | 2, 4, 1, 2, 3, 4];
        let ours = ManifestV1::decode(&ragged[..])
            .expect_err("must fail")
            .to_string();
        let legacy = LegacyManifestV1::decode(&ragged[..])
            .expect_err("must fail")
            .to_string();
        assert!(ours.contains("ManifestV1.chunks"), "{}", ours);
        assert!(legacy.contains("LegacyManifestV1.chunks"), "{}", legacy);
    }

    #[test]
    fn decodes_unpacked_and_split_chunk_lists() {
        let words: Vec<u64> = (1..=1000u64)
            .map(|w| w.wrapping_mul(0x0123_4567_89ab_cdef))
            .collect();

        // Unpacked: one key per word.
        let unpacked = UnpackedChunks {
            chunks: words.clone(),
        }
        .encode_to_vec();
        assert_eq!(ManifestV1::decode(&unpacked[..]).unwrap().chunks, words);

        // Packed, but split over several records, mixed with an
        // unpacked one: a decoder must concatenate them all.
        let mut split = Vec::new();
        for part in [&words[..1], &words[1..400], &words[400..401], &words[401..]] {
            if part.len() == 1 {
                split.extend(
                    UnpackedChunks {
                        chunks: part.to_vec(),
                    }
                    .encode_to_vec(),
                );
            } else {
                split.extend(
                    LegacyManifestV1 {
                        chunks: part.to_vec(),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                );
            }
        }
        assert_eq!(ManifestV1::decode(&split[..]).unwrap().chunks, words);
        assert_eq!(LegacyManifestV1::decode(&split[..]).unwrap().chunks, words);
    }

    #[test]
    fn decodes_a_chunk_list_split_across_buffer_segments() {
        use prost::bytes::Buf;

        let v1 = &samples()[5];
        let bytes = v1.encode_to_vec();
        // Every seventh cut point: some fall in the middle of a word,
        // some on a boundary.
        for cut in (0..bytes.len()).step_by(7) {
            let mut buf = (&bytes[..cut]).chain(&bytes[cut..]);
            let decoded = ManifestV1::decode(&mut buf).unwrap();
            assert_eq!(&decoded, v1);
        }
    }

    /// Times both implementations over a chunk list the size of a
    /// 128 GiB database's (`cargo test --release -- --ignored
    /// --nocapture compare_with_derived`).
    #[test]
    #[ignore]
    fn compare_with_derived() {
        use std::time::Instant;

        let n = 2 * ((128u64 << 30) >> 16) as usize;
        let v1 = ManifestV1 {
            chunks: (0..n as u64)
                .map(|w| w.wrapping_mul(0x9e37_79b9_7f4a_7c15))
                .collect(),
            ..Default::default()
        };
        let legacy = to_legacy(&v1);
        let bytes = v1.encode_to_vec();

        let time = |label: &str, f: &mut dyn FnMut()| {
            let start = Instant::now();
            for _ in 0..10 {
                f();
            }
            eprintln!(
                "{:<32} {:>8.2} ms",
                label,
                start.elapsed().as_secs_f64() * 100.0
            );
        };

        time("decode, derived", &mut || {
            drop(LegacyManifestV1::decode(&bytes[..]).unwrap())
        });
        time("decode, hand-written", &mut || {
            drop(ManifestV1::decode(&bytes[..]).unwrap())
        });
        time("encode (unsized Vec), derived", &mut || {
            let mut out = Vec::new();
            legacy.encode(&mut out).unwrap();
        });
        time("encode_to_vec, hand-written", &mut || {
            drop(v1.encode_to_vec())
        });
    }

    #[test]
    fn rejects_what_the_derived_impl_rejects() {
        let words = LegacyManifestV1 {
            chunks: vec![1, 2, 3],
            ..Default::default()
        }
        .encode_to_vec();
        // Key, length 24, then the words.
        assert_eq!(&words[..2], &[(15 << 3) | 2, 24]);

        // A length that isn't a whole number of words, one that runs
        // past the end, and a truncated buffer.
        let mut ragged = words.clone();
        ragged[1] = 20;
        ragged.truncate(2 + 20);
        let mut overlong = words.clone();
        overlong[1] = 32;
        let truncated = &words[..words.len() - 1];

        for bad in [&ragged[..], &overlong[..], truncated] {
            assert!(LegacyManifestV1::decode(bad).is_err());
            assert!(ManifestV1::decode(bad).is_err());
        }

        // Every length that isn't a whole number of words, shorter
        // than one word as well as longer, both at the end of the
        // buffer and followed by another field.
        for len in 1..=23u8 {
            if len % 8 == 0 {
                continue;
            }

            let mut record = vec![(15 << 3) | 2, len];
            record.extend(&words[2..2 + len as usize]);
            let mut followed = record.clone();
            followed.extend(&[(5 << 3), 1]); // len = 1

            for bad in [&record[..], &followed[..]] {
                assert!(LegacyManifestV1::decode(bad).is_err(), "len {}", len);
                assert!(ManifestV1::decode(bad).is_err(), "len {}", len);
            }
        }
    }

    #[test]
    fn clear_matches_the_derived_impl() {
        for v1 in samples() {
            let mut ours = v1.clone();
            let mut legacy = to_legacy(&v1);
            ours.clear();
            legacy.clear();

            assert_eq!(ours, ManifestV1::default());
            assert_eq!(to_legacy(&ours), legacy);
            // And, like the derive, keeps the buffers it had.
            assert!(ours.chunks.capacity() >= v1.chunks.len());
        }
    }
}
