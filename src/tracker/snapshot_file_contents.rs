//! This module implements the snapshot generation logic
//! (`Tracker::snapshot_file_contents`) of `Tracker`s.
use std::os::unix::fs::FileExt;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tracing::instrument;
use umash::Fingerprint;

use crate::chain_error;
use crate::chain_info;
use crate::chain_warn;
use crate::drop_result;
use crate::fresh_warn;
use crate::loader::is_well_known_fingerprint;
use crate::loader::Chunk;
use crate::manifest_schema::clear_version_id;
use crate::manifest_schema::extract_version_id;
use crate::manifest_schema::fingerprint_file_chunk;
use crate::manifest_schema::fingerprint_sqlite_header;
use crate::manifest_schema::fingerprint_v1_chunk_list;
use crate::manifest_schema::update_version_id;
use crate::manifest_schema::BundledChunk;
use crate::manifest_schema::Manifest;
use crate::manifest_schema::ManifestV1;
use crate::replication_buffer::FullSnapshotRequest;
use crate::replication_buffer::ReplicationBuffer;
use crate::result::Result;

use super::MutationState;
use super::Tracker;
use super::BASE_CHUNK_MIN_LENGTH;
use super::SNAPSHOT_GRANULARITY;

/// What should we do with the current base chunk fingerprint list?
enum BaseChunkAction {
    /// Don't use a base chunk at all.
    None,
    /// Reuse the current base chunk.
    Reuse,
    /// Generate a new base chunk.
    Refresh,
}

impl BaseChunkAction {
    /// Determines what to do with a previous inherited base chunk
    /// list.  The `matches` parameter counts the number of
    /// fingerprints that match between the current chunk fingerprint
    /// list and the inherited base chunk (i.e., the number of 0
    /// fingerprints once the two are xor-ed together), and
    /// `total_size` is the size of the current chunk fingerprint
    /// list.
    fn decide(matches: usize, total_size: usize) -> Self {
        use rand::Rng;
        let mut rng = rand::thread_rng();

        // With this feature, we always return a random action to
        // exercise the rest of the snapshotting code.
        #[cfg(feature = "test_random_chunk_action")]
        return match rng.gen_range(0..3) {
            0 => BaseChunkAction::None,
            1 => BaseChunkAction::Reuse,
            _ => BaseChunkAction::Refresh,
        };

        // If there are enough matches that the random uniform integer
        // is less than the number of matches, keep the old base chunk.
        //
        // We sample from an inclusive range to guarantee there's a
        // small chance of recreating the base chunk even when
        // `matches == total_size`.
        if rng.gen_range(0..=total_size) < matches {
            BaseChunkAction::Reuse
        } else if total_size < BASE_CHUNK_MIN_LENGTH {
            // The list of chunk fingerprints is too short to warrant
            // a base chunk.  Regenerate to nothing.
            BaseChunkAction::None
        } else {
            BaseChunkAction::Refresh
        }
    }
}

/// Re-encodes `chunks` to expose a more compressible list of `u64`s
/// in the manifest.
///
/// On entry, `chunks` contains the real chunk fingerprints (before
/// any xor-ing).  The return value holds the chunk fingerprints,
/// potentially xor-ed with a base chunk.  If a base chunk was xor-ed
/// in, it's the second return value.
fn reencode_flattened_chunks(
    repl: &ReplicationBuffer,
    prev_base: Option<Arc<Chunk>>,
    mut chunks: Vec<u64>,
) -> Result<(Vec<u64>, Option<Arc<Chunk>>)> {
    use std::convert::TryInto;

    let apply_prev_base = |chunks: &mut Vec<u64>| {
        let mut zero = 0;
        // Apply `prev_base`, the previous base chunk, to see what's left.
        if let Some(prev) = prev_base.as_ref() {
            let base_words = prev
                .payload()
                .chunks_exact(std::mem::size_of::<u64>())
                // Safe to unwrap: we get slices of exactly 8 bytes.
                .map(|s| u64::from_le_bytes(s.try_into().unwrap()));

            for (word, base) in chunks.iter_mut().zip(base_words) {
                let result = *word ^ base;
                *word = result;

                zero += (result == 0) as usize;
            }
        }

        zero
    };

    let matches = apply_prev_base(&mut chunks);
    match BaseChunkAction::decide(matches, chunks.len()) {
        BaseChunkAction::None => {
            // Apply `prev_base` again to undo the xors.
            apply_prev_base(&mut chunks);
            return Ok((chunks, None));
        }
        BaseChunkAction::Reuse => return Ok((chunks, prev_base)),
        BaseChunkAction::Refresh => {}
    }

    // Copy the original value of `chunks` in `base`, as little-endian
    // bytes.
    let mut base: Vec<u8> = Vec::with_capacity(chunks.len() * std::mem::size_of::<u64>());

    for chunk in chunks.iter() {
        base.extend(chunk.to_le_bytes());
    }

    // And now un-apply `prev_base`.
    if let Some(prev) = prev_base {
        for (base, prev) in base.iter_mut().zip(prev.payload()) {
            *base ^= prev;
        }
    }

    chunks.fill(0);

    let base_chunk = Chunk::arc_from_bytes(&base);
    std::mem::drop(base);

    if !is_well_known_fingerprint(base_chunk.fprint()) {
        repl.stage_chunk(base_chunk.fprint(), base_chunk.payload())?;
    }

    Ok((chunks, Some(base_chunk)))
}

// These methods are used by the snapshotting logic.
impl Tracker {
    /// Computes the new fingerprint for the sqlite header.
    ///
    /// Returns Ok(None) if the sqlite file is empty (i.e., not created
    /// yet).
    fn generate_header_fprint(&self) -> Result<Option<Fingerprint>> {
        match fingerprint_sqlite_header(&self.file) {
            Some(fprint) => Ok(Some(fprint)),
            None => {
                if let Ok(meta) = self.file.metadata() {
                    if meta.len() == 0 {
                        // If the file is empty, the failure is
                        // benign.  Make sure the next snapshot
                        // definitely starts from scratch.
                        clear_version_id(&self.file).map_err(|e| {
                            chain_error!(e, "failed to clear version xattr on empty db file")
                        })?;
                        return Ok(None);
                    }
                }

                Err(fresh_warn!("invalid db file", path=?self.path))
            }
        }
    }

    /// Reads the current staged manifest, if any.
    pub(super) fn read_current_manifest(&self) -> Result<Option<(Manifest, Option<Arc<Chunk>>)>> {
        let buf = &self.buffer;
        let mut builder = kismet_cache::CacheBuilder::new();

        // We assume any chunk needed to parse the manifest is always
        // available in the staged chunk directory, and make sure to
        // save such chunks during GC.
        //
        // We do that instead of using the test-only
        // `cache_builder_for_source` because the latter does a lot
        // more work in order to look into `ready` and `consuming`
        // subdirectories for data chunk.  However, we (should) always
        // keep the current base chunk in `staged`, so that extra work
        // is useless and could hide logic bugs.
        builder.plain_reader(buf.staged_chunk_directory());
        buf.read_staged_manifest(
            &self.path,
            builder,
            &self.replication_targets.replication_targets,
        )
    }

    fn base_chunk_fprints(current: Option<&Manifest>) -> Option<Vec<Fingerprint>> {
        let v1 = current?.v1.as_ref()?;
        let flattened = &v1.chunks;

        if (flattened.len() % 2) != 0 {
            return None;
        }

        let mut ret = Vec::with_capacity(flattened.len() / 2);

        for i in 0..flattened.len() / 2 {
            ret.push(Fingerprint::new(flattened[2 * i], flattened[2 * i + 1]));
        }

        // If a chunk is bundled with the current manifest, we can't
        // assume it's available in the content-addressed store for us
        // to reuse.  Overwrite it with the zero fingerprint: the
        // loader special-cases that fingerprint and always knows what
        // it corresponds to, even when it's not in the
        // content-addressed store.  If we happen to find that the new
        // chunk at that location matches the zero fingerprint, we
        // don't have to upload anything.
        //
        // The caller (`stage_new_snapshot`) also knows to consider
        // the data at the corresponding file offset dirty and
        // probably stage fresh data for upload.
        let zero_fp = crate::loader::zero_fingerprint();
        for bundled in &v1.bundled_chunks {
            let index = bundled.chunk_index;

            if index < ret.len() as u64 {
                ret[index as usize] = zero_fp;
            }
        }

        Some(ret)
    }
}

/// How do we want to treat the current manifest (that we're about to
/// replace)?
enum CurrentManifest {
    // Don't generate a new snapshot at all.
    UpToDate,
    // Snapshot from scratch.
    Desync,
    // Snapshot from scratch because the copier asked for it
    // (`replication_buffer::request_full_snapshot`), then clear that
    // request.
    Requested(FullSnapshotRequest),
    // Use the previous manifest as an initial snapshot.
    Initial(Manifest, Option<Arc<Chunk>>),
    // The previous manifest does not describe the db file, so read
    // and fingerprint every chunk as for `Desync`, but stage only the
    // chunks whose fingerprint differs from the previous manifest's.
    // See `may_rescan_against`.
    Rescan(Manifest, Option<Arc<Chunk>>),
}

// This impl block has all the snapshot update logic.
//
// While that logic is broken up in named methods, their correctness
// relies on the state (in the `Tracker`, but also in the replication
// buffer stored on the filesystem) set up by prior method calls in
// `snapshot_file_contents`, and should not be invoked in any
// different context.
impl Tracker {
    /// Loads the current manifest and figures out what to do with it.
    fn judge_current_manifest(&self, version_id: &[u8]) -> CurrentManifest {
        // A pending request for a full snapshot overrides everything
        // below: the staged manifest may name chunks that are gone,
        // so we must not reuse anything from it, not even when it
        // looks up to date.
        if let Some(request) = self.buffer.full_snapshot_request() {
            tracing::info!(path=?self.path, "snapshotting from scratch, as requested");
            return CurrentManifest::Requested(request);
        }

        let current_manifest: Option<(Manifest, Option<Arc<Chunk>>)> = self
            .read_current_manifest()
            .map_err(|e| chain_info!(e, "failed to read staged manifest file"))
            .ok()
            .flatten();
        // Whether `current_manifest` describes the db file, as a base
        // to diff against.  When it doesn't, we may still rescan
        // against it.
        let mut trusted = true;

        // If we're snapshotting after a write, we always want to go
        // through the whole process.  We made some changes, let's
        // guarantee we try and publish them.  That's important because,
        // if xattrs are missing, we can sometimes observe an unchanged
        // file header after physical writes to the db file that aren't
        // yet relevant for readers (e.g., after a page cache flush).
        //
        // We must also figure out whether we trust `current_manifest`
        // enough to build our snapshot as a diff on top of that file.
        if self.backing_file_state == MutationState::Dirty {
            let mut up_to_date = false;

            if let Some((manifest, _)) = &current_manifest {
                if let Some(v1) = &manifest.v1 {
                    // The current snapshot seems to have everything
                    // up to our last write transaction.  We can use that!
                    //
                    // Remember to special-case empty version strings: they
                    // never match anything, much like NaNs.
                    if !self.previous_version_id.is_empty()
                        && v1.version_id == self.previous_version_id
                    {
                        up_to_date = true;
                    }

                    // The current snapshot seems to also include
                    // write transaction.  Use it as a base, but
                    // don't bail out, just in case this is a
                    // spurious match.
                    if !version_id.is_empty() && v1.version_id == version_id {
                        up_to_date = true;
                    }
                }
            }

            // If the version ids are empty, something's wrong with
            // xattrs.  If we know we wrote something, but the
            // versions match, our id system must be wrong (probably
            // because xattrs don't work).  Finally, if we know
            // we wrote something but our list of dirty chunks is
            // empty, we probably missed an update.
            //
            // In all cases, we want to force a full snapshot.
            if self.previous_version_id.is_empty() || version_id.is_empty() {
                // Empty version ids are expected: that's what happens
                // when we create a new db, and when we force a full
                // snapshot.
                tracing::debug!(path=?self.path, ?self.previous_version_id,
                               ?version_id, num_dirty=self.dirty_chunks.len(),
                               "forcing a full snapshot due to empty version ids");
                up_to_date = false;
            } else if self.previous_version_id == version_id || self.dirty_chunks.is_empty() {
                tracing::info!(path=?self.path, ?self.previous_version_id,
                               ?version_id, num_dirty=self.dirty_chunks.len(),
                               "forcing a full snapshot due to invalid version ids");
                up_to_date = false;
            }

            // If the manifest isn't up to date, we can't use it.
            if !up_to_date {
                trusted = false;
            }
        } else {
            // If we're doing this opportunistically (not after a write)
            // and the staging manifest seems up to date, there's nothing
            // to do.  We don't even have to update "ready": the `Copier`
            // will read from the staging directory when we don't change it.
            if !version_id.is_empty() {
                if let Some((manifest, _)) = &current_manifest {
                    if matches!(&manifest.v1, Some(v1) if v1.version_id == version_id) {
                        return CurrentManifest::UpToDate;
                    }
                }
            }

            // If we think there's work to do after a read
            // transaction, assume the worst, and rebuild
            // the snapshot from scratch.
            trusted = false;
        }

        match current_manifest {
            None => CurrentManifest::Desync,
            Some((manifest, base)) if trusted => CurrentManifest::Initial(manifest, base),
            Some((manifest, base)) if self.may_rescan_against(&manifest, version_id) => {
                CurrentManifest::Rescan(manifest, base)
            }
            Some(_) => CurrentManifest::Desync,
        }
    }

    /// Determines whether a snapshot that cannot trust the staged
    /// `manifest` to describe the db file may still use its
    /// fingerprints to decide which chunks to stage.
    ///
    /// Without this, losing track of the db file -- its version id no
    /// longer matching the staged manifest's, for whatever reason --
    /// meant re-staging every chunk, and the copier then handling them
    /// all, even when the file had barely changed: another process
    /// writing without the VFS, a crash between commit and publish, a
    /// connection's first snapshot after the file was touched.  A
    /// rescan still reads and fingerprints every chunk, since nothing
    /// tells us which ones changed, but stages only those whose
    /// fingerprint differs from the staged manifest's.
    /// `snapshot_chunks` already does exactly that when its scrub
    /// finds a chunk that disagrees with the base.
    ///
    /// That is sound because of what a staged manifest guarantees:
    /// every chunk it names is still staged, already handed to the
    /// copier, or already uploaded -- barring a race between
    /// concurrent snapshots of the same db, which the incremental path
    /// is exposed to just the same (see `snapshot_file_contents`).
    /// Chunk GC only ever runs right after publishing a manifest:
    /// `maybe_partial_gc` keeps every
    /// chunk that manifest names, and `full_gc` only runs once
    /// `prepare_ready_buffer` has hard-linked them into a ready buffer
    /// for the copier, which deletes chunks only after uploading
    /// them.  A rescan that reuses one of those fingerprints therefore
    /// refers to a chunk readers can find, exactly as an incremental
    /// snapshot does.
    ///
    /// The exception is the copier's repair path.  When it finds
    /// replicated chunks missing, the fix is to re-stage everything,
    /// and reusing fingerprints would republish the missing chunks'
    /// names without the chunks.  `copier::force_full_snapshot` leaves
    /// an explicit request for that, which `judge_current_manifest`
    /// honours before it ever gets here; it also clears the db file's
    /// version id, so an empty id is refused here too, as a second
    /// line.  The request is what makes this sound: the empty id alone
    /// is not, since anything that stamps a fresh id (another
    /// connection's write, say) erases it, and without xattrs the id
    /// is never empty in the first place.
    fn may_rescan_against(&self, manifest: &Manifest, version_id: &[u8]) -> bool {
        if version_id.is_empty()
            || (self.backing_file_state == MutationState::Dirty
                && self.previous_version_id.is_empty())
        {
            return false;
        }

        // A manifest without a usable chunk list has nothing to offer.
        let v1 = match &manifest.v1 {
            Some(v1) if v1.chunks.len() % 2 == 0 => v1,
            _ => return false,
        };

        // Nor does one published without a version id: that is what a
        // snapshot that honoured a full snapshot request, or started
        // from a cleared id, publishes, and the full pass that follows
        // it is the cheap second chance for anything that pass raced
        // with (a concurrent snapshot's GC, say).
        if v1.version_id.is_empty() {
            return false;
        }

        tracing::info!(path=?self.path, staged_version_id=?v1.version_id, ?version_id,
                       "rescanning the db file against the staged manifest");
        true
    }

    /// Snapshots all the 64KB chunks in the tracked file, and returns
    /// the file's size as well, a list of chunk fingerprints, a list
    /// of bundled chunks for the manifest, and the number of chunks
    /// that were actually snapshotted.
    ///
    /// When `rescan` is true, `base` is only a hint: every chunk is
    /// read and compared against it, and only those that differ are
    /// staged (see `may_rescan_against`).
    #[instrument(skip(self, base), err)]
    fn snapshot_chunks(
        &self,
        base: Option<Vec<Fingerprint>>,
        rescan: bool,
    ) -> Result<(u64, Vec<Fingerprint>, Vec<BundledChunk>, usize)> {
        use rand::Rng;
        let mut rng = rand::thread_rng();

        let repl = &self.buffer;
        let len = self
            .file
            .metadata()
            .map_err(|e| chain_error!(e, "failed to stat file", ?self.path))?
            .len();
        let num_chunks = len / SNAPSHOT_GRANULARITY
            + (if (len % SNAPSHOT_GRANULARITY) > 0 {
                1
            } else {
                0
            });
        // Always copy everything in [backfill_begin, num_chunks),
        // in addition to any known dirty chunk.
        let mut backfill_begin: u64;

        // Setup the initial chunk fingerprint vector.
        let mut chunk_fprints = if let Some(fprints) = base {
            // If we're doing incremental snapshotting and the file
            // has grown, make sure to also diff what used to be the
            // last chunk: it can grow implicitly after a write.
            //
            // The same thing could also happen if we wrote to an
            // offset >= the last chunk's first byte.
            //
            // When we observe either situation, we ignore the last
            // chunk in `fprints`.
            let grown = (fprints.len() as u64) < num_chunks;
            let wrote_past_end = self
                .dirty_chunks
                .range(fprints.len() as u64 * SNAPSHOT_GRANULARITY..=u64::MAX)
                .next()
                .is_some();
            let delta = (grown || wrote_past_end) as u64;

            // We definitely don't know anything about what's at or
            // after chunk index `fprints.len()`.  We also don't
            // want to go out of bounds if the new file shrunk.
            backfill_begin = (fprints.len() as u64)
                .clamp(0, num_chunks)
                .saturating_sub(delta);
            fprints
        } else {
            backfill_begin = 0;
            Vec::with_capacity(num_chunks as usize)
        };

        if rescan {
            backfill_begin = 0;
        }

        // And make sure list's size matches the file's.
        chunk_fprints.resize(num_chunks as usize, Fingerprint::new(0, 0));

        // Box this allocation to avoid a 64KB stack allocation.
        let mut buf = Box::new([0u8; SNAPSHOT_GRANULARITY as usize]);

        let mut num_snapshotted: usize = 0;
        let mut bundled_chunks = Vec::new();

        // Updates the snapshot to take into account the data in chunk
        // `chunk_index`.
        //
        // If `expected_fprint` is provided, the corresponding chunk
        // file must have already been staged.
        //
        // Returns true if the new chunk fprint differs from the old one.
        let update = &mut |chunk_index, expected_fprint| -> Result<bool> {
            num_snapshotted += 1;

            let begin = chunk_index * SNAPSHOT_GRANULARITY;
            let end = if (len - begin) > SNAPSHOT_GRANULARITY {
                begin + SNAPSHOT_GRANULARITY
            } else {
                len
            };

            let slice = &mut buf[0..(end - begin) as usize];
            self.file.read_exact_at(slice, begin).map_err(
                |e| chain_error!(e, "failed to read chunk", path=?self.path, begin, end),
            )?;

            let fprint = fingerprint_file_chunk(slice);
            if let Some(expected) = expected_fprint {
                // Our incremental change tracking should work.
                #[cfg(feature = "test_validate_writes")]
                assert_eq!(fprint, expected);

                chunk_fprints[chunk_index as usize] = expected;
            }

            // When a chunk is bundled, we must always send it in.
            let ret = if self.should_bundle_chunk_at_offset(begin) {
                bundled_chunks.push(BundledChunk {
                    chunk_index,
                    chunk_offset: begin,
                    chunk_fprint: Some(fprint.into()),
                    chunk_data: slice.to_vec(),
                });
                Ok(true)
            } else if fprint == chunk_fprints[chunk_index as usize] {
                // Nothing to do, it's all clean
                Ok(false)
            } else {
                // Only stage the chunk if it has changed and isn't
                // statically known to the loader: we don't want our
                // background scans to create useless copy work.
                if !is_well_known_fingerprint(fprint) {
                    repl.stage_chunk(fprint, slice)?;
                }

                Ok(true)
            };

            chunk_fprints[chunk_index as usize] = fprint;
            ret
        };

        for (base, expected_fprint) in &self.dirty_chunks {
            let chunk_index = base / SNAPSHOT_GRANULARITY;

            // Everything greater than or equal to `backfill_begin`
            // will be handled by the loop below.  This avoids
            // snapshotting chunks twice after growing a db file.
            if chunk_index >= backfill_begin {
                // Dirty chunks is a sorted map.  We're not going
                // to do anything with the remaining entries.
                break;
            }

            if update(chunk_index, *expected_fprint)? && expected_fprint.is_some() {
                // `update` found a mismatch, our metadata said we
                // already knew what was there.  Trigger a full
                // rescan.
                tracing::error!(path=?self.path, chunk_index,
                                "forcing resynchronisation scan");
                backfill_begin = 0;
                break;
            }

            // Now do the same for a random chunk index, as a
            // background scan for any desynchronisation we might
            // have missed.
            //
            // This is optional, so don't do it in tests: we don't
            // want to randomly paper over test failures.
            let random_index = rng.gen_range(0..backfill_begin);
            if cfg!(not(feature = "test_vfs"))
                && !self
                    .dirty_chunks
                    .contains_key(&(random_index * SNAPSHOT_GRANULARITY))
            {
                // We don't *have* to get these additional chunks, so
                // we don't want to bubble up errors.
                //
                // However, if we can't confirm that the chunk is
                // clean, force a full scan.
                let result = update(random_index, None).map_err(|e| {
                    chain_error!(e, "failed to scrub random clean chunk",
                                 path=?self.path, random_index)
                });
                if !matches!(result, Ok(false)) {
                    tracing::error!(path=?self.path, random_index, ?result,
                                    "forcing resynchronisation scan");
                    backfill_begin = 0;
                }
            }
        }

        for chunk_index in backfill_begin..num_chunks {
            update(chunk_index, None)?;
        }

        Ok((len, chunk_fprints, bundled_chunks, num_snapshotted))
    }

    /// Stages a new snapshot for the db file's current contents,
    /// based off the current manifest (soon to be previous), if
    /// applicable.
    ///
    /// On success, returns the number of new chunks staged, the list
    /// of chunks referenced by the new manifest, and the new
    /// manifest's base chunk (for xor-diffing), if any.
    fn stage_new_snapshot(
        &mut self,
        header_fprint: Fingerprint,
        version_id: Vec<u8>,
        current_manifest: Option<(Manifest, Option<Arc<Chunk>>)>,
        rescan: bool,
    ) -> Result<(usize, Vec<Fingerprint>, Option<Fingerprint>)> {
        use std::os::unix::fs::MetadataExt;

        fn flatten_chunk_fprints(fprints: &[Fingerprint]) -> Vec<u64> {
            let mut ret = Vec::with_capacity(fprints.len() * 2);

            for fprint in fprints {
                ret.extend(&fprint.hash);
            }

            ret
        }

        // If the current manifest has any bundled chunks, we must
        // mark them as dirty: it doesn't matter that we didn't change
        // them, we can't refer to them without making sure they're
        // available for readers.
        if let Some(v1) = current_manifest.as_ref().and_then(|x| x.0.v1.as_ref()) {
            for bundled in &v1.bundled_chunks {
                self.dirty_chunks.insert(bundled.chunk_offset, None);
            }
        }

        // If we want to bundle something, we should always bundle it.
        // That's the expected steady state, and avoids potential
        // state transition bugs when the previous manifest did not
        // bundle the same set of chunks we want to.
        for offset in self.bundled_chunks_offset_list() {
            self.dirty_chunks.insert(offset, None);
        }

        // Try to get an initial list of chunks to work off.
        let base_fprints = Self::base_chunk_fprints(current_manifest.as_ref().map(|x| &x.0));

        let (len, mut chunks, bundled_chunks, mut copied) =
            self.snapshot_chunks(base_fprints, rescan)?;

        let (ctime, ctime_ns) = match self.file.metadata() {
            Ok(meta) => (meta.ctime(), meta.ctime_nsec() as i32),
            Err(e) => {
                let _ = chain_warn!(e, "failed to fetch file metadata", ?self.path);
                (0, 0)
            }
        };

        let flattened = flatten_chunk_fprints(&chunks);
        let manifest_fprint = fingerprint_v1_chunk_list(&flattened);
        let (compressible, base_chunk) =
            reencode_flattened_chunks(&self.buffer, current_manifest.and_then(|x| x.1), flattened)?;

        let base_fprint = base_chunk.as_ref().map(|x| x.fprint());

        let manifest = Manifest {
            v1: Some(ManifestV1 {
                header_fprint: Some(header_fprint.into()),
                version_id,
                contents_fprint: Some(manifest_fprint.into()),
                len,
                ctime,
                ctime_ns,
                base_chunks_fprint: base_fprint.map(|fp| fp.into()),
                generated_by: crate::manifest_schema::generator_version_bytes(),
                chunks: compressible,
                bundled_chunks,
            }),
        };

        self.buffer.publish_manifest(&self.path, &manifest)?;

        // We published our new manifest, so we'll probably find a
        // reference to `base_chunk` the next time we load the
        // staged manifest.  Let's make sure it remains cached.
        self.recent_base_chunk = base_chunk;

        if let Some(base_fprint) = base_fprint {
            copied += 1;
            chunks.push(base_fprint);
        }

        Ok((copied, chunks, base_fprint))
    }

    /// Attempt to publish a new ready manifest if possible.
    ///
    /// The current staged manifest must only refer to chunks in
    /// `chunks`.
    ///
    /// Returns whether a new ready manifest was published.
    fn maybe_update_ready_buffer(&self, chunks: &[Fingerprint]) -> Result<bool> {
        let buf = &self.buffer;

        // Can't publish a new ready manifest if one already exists.
        if buf.has_ready_manifest(&self.path) {
            return Ok(false);
        }

        let ready = buf.prepare_ready_buffer(chunks)?;
        Ok(buf
            .publish_ready_buffer(ready)
            .map_err(|e| chain_info!(e, "failed to publish ready buffer", path=?self.path))
            .is_ok())
    }

    /// Performs a full chunk GC: we only want to keep the
    /// `base_chunk` for the manifest we just published.
    fn full_gc(&self, base_chunk: Option<Fingerprint>) {
        let chunks = base_chunk.iter().copied().collect::<Vec<_>>();
        drop_result!(self.buffer.gc_chunks(&chunks),
                     e => chain_info!(e, "failed to clear all staged chunks", path=?self.path));
        self.chunk_counter.store(0, Ordering::Relaxed);
    }

    /// Potentially performs a GC that keeps around all the `chunks`
    /// used in the manifest we just staged.
    ///
    /// We only perform that GC from time to time to amortise the cost
    /// of listing all the staged chunks, the chunks we won't delete,
    /// in particular.
    fn maybe_partial_gc(&self, copied: usize, chunks: Vec<Fingerprint>) {
        use rand::Rng;

        let mut rng = rand::thread_rng();
        // Always increment the chunk counter by at least one:
        // we did *some* work here.
        let work = (copied as u64).saturating_add(1);
        let total_count = self
            .chunk_counter
            .fetch_add(work, Ordering::Relaxed)
            .saturating_add(work);

        // If the ready buffer is stale, we can only remove
        // now-useless chunks, with probability slightly
        // greater than copied / chunks.len(): a GC wastes
        // time linear in `chunks.len()` (the time it takes to
        // scan chunks we don't want to delete), so we
        // amortise that with randomised counting.
        //
        // We trigger a gc with low probability even when
        // `copied == 0` to help eventually clear up unused
        // chunks.  The probability is low enough that we can
        // amortise the wasted work as constant overhead for
        // each call to `snapshot_file_contents`.
        //
        // We also trigger based on a deterministic counter, but
        // hopefully much more rarely than via the random
        // criterion: we want to avoid really long delays between
        // GCs, however unlikely they may be.
        if copied >= rng.gen_range(0..=chunks.len() / 4) || total_count / 2 >= chunks.len() as u64 {
            drop_result!(self.buffer.gc_chunks(&chunks),
                         e => chain_info!(e, "failed to gc staged chunks", path=?self.path));
            self.chunk_counter.store(0, Ordering::Relaxed);
        }
    }

    /// Snapshots the contents of the tracked file to its replication
    /// buffer.  Concurrent threads or processes may be doing the same,
    /// but the contents of the file can't change, since we still hold
    /// a sqlite read lock on the db file.
    #[instrument(skip(self), err)]
    pub(super) fn snapshot_file_contents(&mut self) -> Result<()> {
        let header_fprint = match self.generate_header_fprint()? {
            Some(fprint) => fprint,
            // If there's no header, we don't have a sqlite DB file to
            // snapshot yet.
            None => return Ok(()),
        };

        let version_id = extract_version_id(&self.file, Some(header_fprint), Vec::new());
        // If we can't find any version id, try to set one for the next run.
        if version_id.is_empty() {
            drop_result!(update_version_id(&self.file, None),
                         e => chain_warn!(e, "failed to force populate version xattr", path=?self.path));
        }

        let mut honoured_request = None;
        let (current_manifest, rescan): (Option<(Manifest, Option<Arc<Chunk>>)>, bool) =
            match self.judge_current_manifest(&version_id) {
                CurrentManifest::UpToDate => return Ok(()),
                CurrentManifest::Desync => (None, false),
                CurrentManifest::Requested(request) => {
                    honoured_request = Some(request);
                    (None, false)
                }
                CurrentManifest::Initial(manifest, base) => (Some((manifest, base)), false),
                CurrentManifest::Rescan(manifest, base) => (Some((manifest, base)), true),
            };

        #[cfg(test)]
        tests::run_after_judging_hook();

        // We don't *have* to overwrite the .metadata file, but we
        // should create it if it's missing: without that file, the
        // copier can't make progress.
        self.buffer
            .ensure_staging_dir(&self.replication_targets, /*overwrite_meta=*/ false);

        // Publish an updated snapshot, and remember the chunks we
        // care about.
        //
        // A snapshot that honours a full snapshot request publishes
        // without a version id, whatever the file's is, so that the
        // next snapshot rebuilds from scratch once more (see below).
        let version_id = if honoured_request.is_some() {
            Vec::new()
        } else {
            version_id
        };
        let (copied, chunks, base_chunk) =
            self.stage_new_snapshot(header_fprint, version_id, current_manifest, rescan)?;

        // Every chunk is now staged afresh, and the staged manifest
        // names only those, so this snapshot did what the request
        // asked.  That is not quite a guarantee that every chunk
        // reaches the copier: a concurrent snapshot that judged the
        // staged manifest before the request appeared, and so did not
        // stage the missing chunks, can still garbage collect ours
        // before we link them into a ready buffer.  That race predates
        // the request.  If we publish last, our manifest has no
        // version id, so the next snapshot starts from scratch again
        // (`may_rescan_against` refuses it) and re-stages the chunk;
        // if the other snapshot publishes last, only the copier's next
        // patrol of that chunk finds it missing and asks again.
        if let Some(request) = honoured_request {
            self.buffer.clear_full_snapshot_request(&request);
        }

        let published = self.maybe_update_ready_buffer(&chunks)?;

        #[cfg(feature = "test_validate_reads")]
        self.validate_all_snapshots();

        // We did something.  Tell the copier.
        self.copier.signal_ready_buffer();

        // GC is opportunistic, failure is OK.  What's important to
        // the copier is that we only remove chunks after attempting
        // to publish the ready buffer.
        if published {
            self.full_gc(base_chunk);
        } else {
            self.maybe_partial_gc(copied, chunks);
        }

        // There is no further work to do while the sqlite read
        // lock is held; any temporary file or directory that's
        // still in flight either was left behind by a crashed
        // process, or belongs to a thread that will soon discover
        // it has no work to do.
        //
        // Either way, we can delete everything; clean up is
        // also opportunistic, so failure is OK.
        drop_result!(self.buffer.cleanup_scratch_directory(),
                     e => chain_info!(e, "failed to clear scratch directory", path=?self.path));

        #[cfg(feature = "test_validate_writes")]
        self.compare_snapshot().expect("snapshots must match");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    thread_local! {
        /// Runs once, right after the next snapshot on this thread has
        /// judged the staged manifest: lets a test change the world
        /// between that decision and what follows from it.
        static AFTER_JUDGING: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            std::cell::RefCell::new(None);
    }

    pub(super) fn run_after_judging_hook() {
        if let Some(hook) = AFTER_JUDGING.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    fn after_judging(hook: impl FnOnce() + 'static) {
        AFTER_JUDGING.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    use super::super::MutationState;
    use super::super::Tracker;
    use super::super::SNAPSHOT_GRANULARITY;
    use crate::manifest_schema::fingerprint_file_chunk;
    use crate::replication_buffer::fingerprint_chunk_name;
    use crate::replication_buffer::ReplicationBuffer;
    use crate::replication_target::ReplicationTargetList;
    use std::os::unix::fs::FileExt;

    /// Chunks with distinct, non-zero content at the start of the db:
    /// chunks of zeroes are well known to the loader and never staged.
    const REAL_CHUNKS: u64 = 8;

    /// Size of the test db, in chunks: past the base-chunk threshold,
    /// so the staged chunk list is xor-differenced, as for any large
    /// database.
    const DB_CHUNKS: u64 = 320;

    /// Builds a `Tracker` over a sparse db file of `DB_CHUNKS` chunks
    /// in `dir`, with a header real enough for
    /// `fingerprint_sqlite_header`.  `init` truncates and stamps the
    /// file; pass false for a second connection to an existing
    /// database (and spool directory), as after a restart.
    fn test_tracker(dir: &tempfile::TempDir, init: bool) -> Tracker {
        use std::collections::BTreeMap;
        use std::mem::ManuallyDrop;
        use std::sync::atomic::AtomicU64;

        let db_path = dir.path().join("db");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(init)
            .open(&db_path)
            .expect("must open db");
        if init {
            file.set_len(DB_CHUNKS * SNAPSHOT_GRANULARITY)
                .expect("must size db");
            file.write_all_at(&[0x5au8; 256], 0)
                .expect("must write header");
        }

        Tracker {
            file: ManuallyDrop::new(file),
            path: db_path,
            buffer: ReplicationBuffer::new_for_test(dir.path().to_owned()),
            copier: crate::copier::Copier::get_global_copier(),
            replication_targets: ReplicationTargetList {
                replication_targets: Vec::new(),
            },
            chunk_counter: AtomicU64::new(0),
            cached_uuid: None,
            dirty_chunks: BTreeMap::new(),
            backing_file_state: MutationState::Unknown,
            previous_version_id: Vec::new(),
            recent_base_chunk: None,
        }
    }

    /// A fresh database with `REAL_CHUNKS` chunks of content, snapshotted.
    fn snapshotted_tracker(dir: &tempfile::TempDir) -> Tracker {
        let mut tracker = test_tracker(dir, /*init=*/ true);
        for i in 0..REAL_CHUNKS {
            tracker
                .file
                .write_all_at(&[0x30u8 + i as u8; 4096], i * SNAPSHOT_GRANULARITY)
                .expect("must write");
            tracker.flag_write(std::ptr::null(), i * SNAPSHOT_GRANULARITY, 4096);
        }
        tracker.snapshot().expect("first snapshot must succeed");

        // The premise of `staged_real_chunks` as an oracle: the first
        // snapshot published a ready buffer, and `full_gc` took every
        // real chunk back out of "staging/chunks".
        assert_eq!(staged_real_chunks(&tracker), Vec::<u64>::new());
        tracker
    }

    /// Returns which of the first `REAL_CHUNKS` chunks of the db file,
    /// by index, have a file in "staging/chunks" right now.
    ///
    /// By name rather than by count: a snapshot may also stage a fresh
    /// base chunk and GC the old one, at random under
    /// `test_random_chunk_action`, which makes counts ambiguous.
    fn staged_real_chunks(tracker: &Tracker) -> Vec<u64> {
        let names: std::collections::HashSet<String> =
            std::fs::read_dir(tracker.buffer.staged_chunk_directory())
                .map(|entries| {
                    entries
                        .flatten()
                        .filter_map(|entry| entry.file_name().into_string().ok())
                        .collect()
                })
                .unwrap_or_default();

        let mut buf = vec![0u8; SNAPSHOT_GRANULARITY as usize];
        (0..REAL_CHUNKS)
            .filter(|i| {
                tracker
                    .file
                    .read_exact_at(&mut buf, i * SNAPSHOT_GRANULARITY)
                    .expect("must read");
                names.contains(&fingerprint_chunk_name(&fingerprint_file_chunk(&buf)))
            })
            .collect()
    }

    /// Changes chunk `index` and the header behind Verneuil's back, as
    /// a process writing without the VFS would: the version id moves,
    /// and no tracker knows which chunks changed.
    fn write_behind_verneuils_back(tracker: &Tracker, index: u64) {
        tracker
            .file
            .write_all_at(&[0xc3u8; 4096], index * SNAPSHOT_GRANULARITY)
            .expect("must write");
        tracker
            .file
            .write_all_at(&[0x70 + index as u8; 4], 24) // sqlite's file change counter
            .expect("must write");
    }

    /// Writes chunk `index` through the tracker, as a write transaction
    /// in the VFS would.
    fn write_through_tracker(tracker: &mut Tracker, index: u64) {
        tracker.note_exclusive_lock();
        tracker
            .file
            .write_all_at(&[0xe0 + index as u8; 4096], index * SNAPSHOT_GRANULARITY)
            .expect("must write");
        tracker.flag_write(std::ptr::null(), index * SNAPSHOT_GRANULARITY, 4096);
    }

    /// Asserts that the staged manifest describes the db file exactly:
    /// every fingerprint a reader gets back matches the file's contents.
    fn assert_staged_manifest_matches_file(tracker: &Tracker) {
        let (manifest, _) = tracker
            .read_current_manifest()
            .expect("must read")
            .expect("must have a staged manifest");
        let v1 = manifest.v1.expect("must have v1");
        assert_eq!(v1.chunks.len() as u64, 2 * DB_CHUNKS);

        let mut buf = vec![0u8; SNAPSHOT_GRANULARITY as usize];
        for i in 0..DB_CHUNKS {
            tracker
                .file
                .read_exact_at(&mut buf, i * SNAPSHOT_GRANULARITY)
                .expect("must read");
            let expected = fingerprint_file_chunk(&buf);
            let i = i as usize;
            assert_eq!(
                (v1.chunks[2 * i], v1.chunks[2 * i + 1]),
                (expected.hash[0], expected.hash[1]),
                "chunk {}",
                i
            );
        }
    }

    /// Losing track of the db file -- its version id no longer
    /// matching the staged manifest's -- used to mean re-staging every
    /// chunk.  A rescan reads them all, but stages only the one that
    /// changed, and the manifest it publishes must still describe the
    /// file exactly, chunk for chunk.
    ///
    /// Runs under `no_xattr` too: the version id is then the header's
    /// fingerprint, which the write behind our back also moves.
    #[test]
    fn a_rescan_stages_only_what_changed() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        write_behind_verneuils_back(&tracker, 3);

        // A fresh connection: no idea what changed, only a staged
        // manifest that no longer matches the file.
        let mut cold = test_tracker(&dir, /*init=*/ false);
        let version_id = crate::manifest_schema::extract_version_id(
            &cold.file,
            crate::manifest_schema::fingerprint_sqlite_header(&cold.file),
            Vec::new(),
        );
        assert!(!version_id.is_empty());
        assert!(matches!(
            cold.judge_current_manifest(&version_id),
            super::CurrentManifest::Rescan(..)
        ));

        cold.snapshot().expect("rescan snapshot must succeed");

        // Only chunk 3 changed (chunk 0 is bundled, never staged).
        // Without the rescan, chunks 1 through 7 would all be here.
        assert_eq!(staged_real_chunks(&cold), vec![3]);
        assert_staged_manifest_matches_file(&cold);
    }

    /// The same, from a write transaction: the writer's pre-write
    /// version id no longer matches the staged manifest, because the
    /// file changed behind our back before the transaction began.  The
    /// snapshot must not trust the manifest as a base -- it would
    /// never re-read the chunk changed behind our back -- but may
    /// rescan against it.
    #[test]
    fn a_write_after_losing_track_rescans() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let mut tracker = snapshotted_tracker(&dir);
        write_behind_verneuils_back(&tracker, 3);

        write_through_tracker(&mut tracker, 5);
        tracker.snapshot().expect("snapshot must succeed");

        assert_eq!(staged_real_chunks(&tracker), vec![3, 5]);
        assert_staged_manifest_matches_file(&tracker);
    }

    /// The copier repairs missing replicated chunks by asking for a
    /// from-scratch snapshot (`copier::force_full_snapshot`).  That
    /// request must win even over a staged manifest that is otherwise
    /// perfectly usable -- up to date, even -- and be cleared once
    /// honoured.
    #[test]
    fn a_full_snapshot_request_restages_everything() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        crate::replication_buffer::request_full_snapshot(dir.path()).expect("must request");

        let mut cold = test_tracker(&dir, /*init=*/ false);
        assert!(cold.buffer.full_snapshot_request().is_some());
        cold.snapshot().expect("snapshot must succeed");

        // Every chunk but the bundled chunk 0, though nothing changed.
        assert_eq!(
            staged_real_chunks(&cold),
            (1..REAL_CHUNKS).collect::<Vec<_>>()
        );
        assert_staged_manifest_matches_file(&cold);
        assert_eq!(cold.buffer.full_snapshot_request(), None);

        // It published without a version id, so the next snapshot
        // rebuilds from scratch once more, even though the file's id
        // never changed.
        let version_id = crate::manifest_schema::extract_version_id(
            &cold.file,
            crate::manifest_schema::fingerprint_sqlite_header(&cold.file),
            Vec::new(),
        );
        assert!(!version_id.is_empty());
        assert!(matches!(
            cold.judge_current_manifest(&version_id),
            super::CurrentManifest::Desync
        ));

        // And, once honoured, snapshots go back to normal.
        drop(tracker);
        write_through_tracker(&mut cold, 2);
        cold.snapshot().expect("snapshot must succeed");
        assert_staged_manifest_matches_file(&cold);
    }

    /// A request that appears while a snapshot is already under way --
    /// after it has judged the staged manifest -- was not honoured by
    /// that snapshot, so it must not be cleared by it either.
    #[test]
    fn a_request_made_mid_snapshot_survives_it() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let mut tracker = snapshotted_tracker(&dir);

        let spool = dir.path().to_owned();
        after_judging(move || {
            crate::replication_buffer::request_full_snapshot(&spool).expect("must request")
        });
        write_through_tracker(&mut tracker, 2);
        tracker.snapshot().expect("snapshot must succeed");

        assert!(
            tracker.buffer.full_snapshot_request().is_some(),
            "the request must survive the snapshot that started before it"
        );

        // The next snapshot honours it.
        write_through_tracker(&mut tracker, 4);
        tracker.snapshot().expect("snapshot must succeed");
        assert_eq!(tracker.buffer.full_snapshot_request(), None);
        assert_eq!(
            staged_real_chunks(&tracker),
            (1..REAL_CHUNKS).collect::<Vec<_>>()
        );
    }

    /// The snapshot that honours a request clears that request, not a
    /// newer one that the copier made while it was under way.
    #[test]
    fn honouring_a_request_spares_a_newer_one() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        crate::replication_buffer::request_full_snapshot(dir.path()).expect("must request");
        drop(tracker);

        let mut cold = test_tracker(&dir, /*init=*/ false);
        let honoured = cold
            .buffer
            .full_snapshot_request()
            .expect("must see the request");
        let spool = dir.path().to_owned();
        after_judging(move || {
            crate::replication_buffer::request_full_snapshot(&spool).expect("must request")
        });
        cold.snapshot().expect("snapshot must succeed");

        let left = cold
            .buffer
            .full_snapshot_request()
            .expect("the newer request must survive");
        assert_ne!(left, honoured);
    }

    /// A request is only cleared once a from-scratch snapshot has
    /// actually been staged: if honouring it fails partway, it stays
    /// for the next attempt.
    #[test]
    fn a_request_survives_a_failed_attempt_to_honour_it() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        crate::replication_buffer::request_full_snapshot(dir.path()).expect("must request");
        drop(tracker);

        // Make staging chunks fail: their scratch directory becomes a
        // plain file.
        let scratch = dir.path().join("staging").join("scratch");
        let broken = scratch.clone();
        after_judging(move || {
            std::fs::remove_dir_all(&broken).expect("must remove scratch");
            std::fs::write(&broken, b"not a directory").expect("must break scratch");
        });
        let mut cold = test_tracker(&dir, /*init=*/ false);
        assert!(cold.snapshot().is_err(), "staging must fail");
        assert!(
            cold.buffer.full_snapshot_request().is_some(),
            "a request must survive a failed attempt to honour it"
        );

        // Once staging works again, the next snapshot honours it.
        std::fs::remove_file(&scratch).expect("must unbreak scratch");
        let mut cold = test_tracker(&dir, /*init=*/ false);
        cold.snapshot().expect("snapshot must succeed");
        assert_eq!(cold.buffer.full_snapshot_request(), None);
        assert_eq!(
            staged_real_chunks(&cold),
            (1..REAL_CHUNKS).collect::<Vec<_>>()
        );
    }

    /// What the request is for: the copier's other repair step,
    /// clearing the version id, is erased by anything that stamps a
    /// fresh one -- here, a write through a connection without a
    /// tracker, as `vfs_ops` does -- while the stale manifest survives
    /// (the copier failed to delete it, or had not got there yet).  An
    /// empty id is then no longer there to refuse the rescan; the
    /// request still is.
    #[test]
    fn a_full_snapshot_request_survives_a_fresh_version_id() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        crate::replication_buffer::request_full_snapshot(dir.path()).expect("must request");
        crate::manifest_schema::clear_version_id(&tracker.file).expect("must clear");
        write_behind_verneuils_back(&tracker, 3);
        crate::manifest_schema::update_version_id(&tracker.file, None).expect("must stamp");

        let mut cold = test_tracker(&dir, /*init=*/ false);
        cold.snapshot().expect("snapshot must succeed");

        assert_eq!(
            staged_real_chunks(&cold),
            (1..REAL_CHUNKS).collect::<Vec<_>>()
        );
        assert_staged_manifest_matches_file(&cold);
    }

    /// A from-scratch snapshot publishes its manifest without a version
    /// id, and the next snapshot must not rescan against that: the
    /// full pass that follows is the second chance for whatever the
    /// first one raced with.
    // Not under `no_xattr`, where clearing the version id is a no-op.
    #[cfg(not(feature = "no_xattr"))]
    #[test]
    fn a_manifest_published_without_a_version_id_is_not_rescanned() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        crate::manifest_schema::clear_version_id(&tracker.file).expect("must clear");

        let mut cold = test_tracker(&dir, /*init=*/ false);
        cold.snapshot().expect("snapshot must succeed");
        let (manifest, _) = cold
            .read_current_manifest()
            .expect("must read")
            .expect("must have a staged manifest");
        assert!(manifest.v1.expect("must have v1").version_id.is_empty());

        // The file then changes behind our back: without the empty id,
        // this would be a rescan.
        write_behind_verneuils_back(&cold, 3);
        crate::manifest_schema::update_version_id(&cold.file, None).expect("must stamp");
        let cold = test_tracker(&dir, /*init=*/ false);
        let version_id = crate::manifest_schema::extract_version_id(
            &cold.file,
            crate::manifest_schema::fingerprint_sqlite_header(&cold.file),
            Vec::new(),
        );
        assert!(!version_id.is_empty());
        assert!(matches!(
            cold.judge_current_manifest(&version_id),
            super::CurrentManifest::Desync
        ));
    }

    /// Without a request, a cleared version id alone must still keep
    /// the stale manifest from being rescanned against, as a second
    /// line behind the request.
    // Not under `no_xattr`, where clearing the version id is a no-op.
    #[cfg(not(feature = "no_xattr"))]
    #[test]
    fn a_cleared_version_id_still_restages_everything() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let tracker = snapshotted_tracker(&dir);
        crate::manifest_schema::clear_version_id(&tracker.file).expect("must clear");

        let mut cold = test_tracker(&dir, /*init=*/ false);
        assert!(
            matches!(cold.read_current_manifest(), Ok(Some(_))),
            "the stale manifest must still be there"
        );
        cold.snapshot().expect("snapshot must succeed");

        // Every chunk but the bundled chunk 0.
        assert_eq!(
            staged_real_chunks(&cold),
            (1..REAL_CHUNKS).collect::<Vec<_>>()
        );
    }

    /// The same for a write transaction that began on a cleared id:
    /// its pre-write version id is empty, and that too must refuse the
    /// rescan.
    // Not under `no_xattr`, where clearing the version id is a no-op.
    #[cfg(not(feature = "no_xattr"))]
    #[test]
    fn a_write_from_a_cleared_version_id_restages_everything() {
        let dir = tempfile::tempdir().expect("must create temp dir");
        let mut tracker = snapshotted_tracker(&dir);
        crate::manifest_schema::clear_version_id(&tracker.file).expect("must clear");

        write_through_tracker(&mut tracker, 2);
        assert!(tracker.previous_version_id.is_empty());
        tracker.snapshot().expect("snapshot must succeed");

        assert_eq!(
            staged_real_chunks(&tracker),
            (1..REAL_CHUNKS).collect::<Vec<_>>()
        );
    }
}
