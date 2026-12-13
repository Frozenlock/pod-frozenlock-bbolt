# Change Log

## [Unreleased]

## [0.1.5]

- Bound `bolt.Compact` to 64 MiB incremental commits (`compactTxMaxSize`) so
  compacting multi-GB databases runs in bounded RAM instead of buffering the
  entire database in Go heap.
- Per-database lifecycle locking (`maintenance` / `gate`) and per-transaction
  synchronization (`use` mutex + synchronous `reserve` before async dispatch):
  eliminates mmap use-after-close races during `compact`/`close`/`rollback`,
  prevents orphaned lazy writers, coalesces concurrent first ops, rejects
  pending commits, and removes the global `closeMu` deadlock across DBs.
- Hardened compaction replacement: unique `os.CreateTemp` FD handoff, symlink
  resolution, hardlink rejection, mandatory `dst.Sync()`, POSIX parent-directory
  `fsync`, and guaranteed reopen-or-evict recovery after `db.Close()`.
- Fixed `:json` Transit projection when Babashka emits `"^N"` cache references
  by falling back conservatively to returning the whole document (`["doc", raw]`).
- Hardened envelope parsing/mutation and compression: checked arithmetic and
  centralized bounds-checked slicing, bounded zstd decoder memory/concurrency
  and encoder concurrency (`2`), fixed zero-length small fields, removed forced
  single-segment >512 MiB asymmetry, and added strict pre-mutation write
  argument validation.
- Pinned `stats` inside a transaction/view, validated exact `ns+"/"` var prefix,
  drained worker goroutines on shutdown, added `go test -race` to CI, and moved
  release version consistency checks before GoReleaser publication.

## [0.1.4]

- `set-field` upserts one field of an envelope: it replaces the field when it
  is there and appends it when it is not. `put-field` errors on a missing
  field, so the adapter had to read, decode, re-encode and rewrite the whole
  document to add one. Returns `[status payload]` - `ok`, `added`, `nodoc`,
  `plain` (with the document as the payload, so the caller need not fetch it
  again) or `full` (the header's uint16 limits would be exceeded).
- `delete-field` removes one field of an envelope in place, the mirror of
  `set-field`. Returns `ok`, `missing`, `nodoc` or `plain`.
- `plainKeyForm` derives the in-map form for number, boolean and nil keys, so
  a projection on such a key no longer drops the field. The empty-string key
  was also missed: the length test was `>` where it needed `>=`.
- A key with no in-map form now makes the plain projection fall back to the
  whole document instead of silently dropping the field.

## [0.1.3]

- `commit` of an id the pod does not know is an error instead of a silent
  success. It happens when `close` rolls a live transaction back under its
  owner, and reporting success there is silent data loss. `rollback` stays
  idempotent.
- `get-many` rejects a key that is not a string. A nil key became `""` and was
  skipped, so the caller silently got fewer documents than it asked for.
- `withTx` reports the transaction's error instead of the handle lookup's, so
  a failed begin is no longer hidden behind "no such handle".
- `begin` records a read transaction as read-only. It was always recorded as
  writable, which only worked because `finish` also checks `tx.Writable()`.
- A tombstone is cleared when the begin it was left for fails, instead of
  sitting in the map forever.
- `scan-paths` projects a PLAIN document again. `projectPlainJSON` required the
  value to start with `{`, which is the `:json-verbose` shape; the adapter
  writes `:json`, where a map is the array `["^ ",k,v,...]`. It never fired, so
  every `:only`, `fetch-count` and `delete-many!` on a document under 2 KB
  shipped and decoded the whole thing. The keys are matched in the form transit
  uses inside a map (`~:id`) and returned in the form the caller sent
  (`["~#'","~:id"]`), so the client can decode them.

## [0.1.2]

- A transaction whose first operation was abandoned while it waited for the
  writer slot no longer orphans itself. The transaction begins lazily, so the
  client's rollback could arrive before the pod had registered it; the pod
  then registered it anyway and nobody ever finished it, taking bbolt's single
  writer slot for good. `finish` on an unknown id now leaves a tombstone that
  the pending begin checks.
- `tx` holds `closeMu` across the begin, like `begin`. A compaction holds it
  for its whole run and closes the database, so a transaction that began under
  it could be closed out from under the caller.
- `finish` looks the id up and leaves its tombstone under one lock. In two
  critical sections a begin could register in between and never be finished -
  the same orphan, in a narrower window.
- A tombstone is only left when a begin is actually pending. Before, every
  transaction that never touched the pod - `(transact! d identity)`, an empty
  `upsert-many!`, an `f` that throws before its first operation - left one
  behind forever, and the set was cleared wholesale at 4096, which could drop
  the one that mattered.

## [0.1.1]

- A transaction that only reads commits as a rollback instead of a commit, so
  it skips the fsync. `finish` now checks the transaction was begun writable
  as well as dirty.
- `get-path` answers `["nodoc" ""]` for an absent document, distinct from
  `["missing" ""]` for a document that has no such field. The adapter needs the
  difference: a missing field still has a document to fall back to.

## [0.1.0]

First release.

- Ordered key/value buckets with ACID transactions (`begin`, `begin-read`,
  `commit`, `rollback`).
- Point reads and writes, bulk reads and writes, range scans, projected scans.
- Document envelopes: a byte-offset header plus independently compressed field
  blobs, so a single-field read does not pay for the whole document.
- `version` var.

Fixed before the first release:

- Compaction could discard a write that committed while it ran. The copy reads
  a snapshot and the file is then swapped in wholesale, so the writer slot is
  now held for the whole compaction.
- A plain value that happens to start with the envelope marker was read back as
  a malformed envelope. Detection now requires the header to parse, and a value
  whose header does not parse is returned as a plain document.
- Envelope headers store the field count and each key length as `uint16`;
  values that did not fit were silently truncated, dropping fields on read.
  They are now rejected before the write.
- Envelopes written under the earlier `DRS1` marker still decode.
- `count` reported the last COMMITTED state inside a write transaction: it used
  `Bucket.Stats().KeyN`, which walks the on-disk pages, and pages are only
  written at commit. It returned 0 for a bucket created in the same
  transaction, and a stale number after any put or delete. The count is now
  kept in the bucket's `Sequence` field, maintained by every write that can
  change the key set - so it is correct inside a transaction and O(1), where a
  cursor walk would have been correct but O(n).
