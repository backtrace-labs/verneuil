Incremental change tracking
===========================

Relevant code: `src/tracker.rs`.

Verneuil replication is based on snapshots, so it's always correct to
snapshot a database file's state from scratch.  However, that can be
slow, so the change tracking logic attempts to detect when it's safe
to update a pre-existing snapshot incrementally.

When the Verneuil VFS intercepts the beginning of a write transaction
commit (when sqlite acquires the write lock), it saves a summary of
the database's state.  Minimally, this state includes 
[sqlite's 32-bit change counter](https://www.sqlite.org/fileformat.html#file_change_counter);
when the filesystem supports extended attributes, we mix in a
Verneuil-specific version UUID; that UUID is replaced with a fresh
value before the first physical write in each transaction.

Once the transaction is fully committed, the change tracker then
compares that summary with that saved in the most recent snapshot.
Only if they match can that snapshot be updated incrementally.  The
VFS knows what file offsets it just updated in the previous write
transaction, and updates the snapshot's entries for the corresponding
chunks.  Everything else can stay as is.

This approach is safe against crashes, even after transaction commit,
because the updated snapshot is published to disk atomically.  Until
the snapshot is fully updated, a crash in the change tracking logic
will result in a mismatch between the source database file and the
most recent snapshot.  The next write transaction will detect the
mismatch and rebuild the snapshot by reading every chunk of the
file again (see "Rescanning" below).

At first sight, the change counter should suffice; it is definitely
necessary in order to detect writes by other VFSes than Verneuil
(e.g., ad hoc updates with the sqlite shell).  However, sqlite may
write to the database file without updating the change counter.  For
example, when a large transaction is flushed to disk and aborted, the
change counter is left untouched, but pages in the freelist aren't
rolled back.  In theory, the contents of these pages is irrelevant, so
it doesn't matter that they're not replicated.  In practice, this makes
byte-level comparisons fail during testing, so we opportunistically
mix in a UUID.

Incremental replication is only invoked conservatively: never after a
reboot, nor immediately after [rolling back a hot journal](https://www.sqlite.org/atomiccommit.html#_rollback).
In the first case, Verneuil will fail to find any replication state,
since the replication buffer is tagged with a boot id, and will build
a fresh snapshot.  In the second case, the sqlite change counter will
match, but the UUID xattr will not, so Verneuil will not trust the
preexisting snapshot to describe the file: usually it builds a fresh
one, because the failed transaction's snapshot attempt cleared the
version id, and otherwise it rescans the file (below).

Rescanning
----------

When the most recent snapshot no longer matches the database file,
Verneuil cannot know which chunks changed, so it reads and
fingerprints every chunk again.  It still compares each fingerprint
with the stale snapshot's, though, and only stages (prepares for
upload) the chunks that differ.  That is safe because every chunk a
staged snapshot names is still staged, already handed to the copier,
or already uploaded (barring a race between concurrent snapshots of
the same database, which incremental updates are exposed to just the
same, and which the copier's patrol eventually repairs).  Chunk garbage collection only ever runs right
after a snapshot is published: either it keeps every chunk that
snapshot names, or it runs after that snapshot's chunks were also
hard-linked into the copier's "ready" buffer, and the copier only
deletes chunks once it has uploaded them.

The exception is when replicated chunks have gone missing.  When the
`Copier`'s daily patrol fails to find a chunk it wants to keep alive,
it leaves a `.force_full_snapshot` request in the replication buffer
(and also clears the database's version id and deletes the staged
snapshot).  Every snapshot that starts while the request is pending
honours it before anything else: it reuses nothing from the staged
snapshot, re-stages every chunk, and only then clears the request.
(A snapshot already under way when the request appears neither
honours nor clears it; the next one does.)  The request is a file
rather than something inferred from the version id, because the
version id can be re-stamped by another connection before the next
snapshot, and is never empty on filesystems without xattrs.
