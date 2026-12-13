# pod-frozenlock-bbolt

A [babashka](https://babashka.org) pod exposing
[bbolt](https://github.com/etcd-io/bbolt) — an embedded B+tree key/value
store — as a generic ordered key/value store with ACID transactions.

The pod is deliberately dumb. It stores opaque strings in buckets, keeps keys
ordered, and gives you transactions. It has **no query language**: filtering,
sorting and projection are the caller's business, built on top of `scan`.

## Usage

```clojure
(require '[babashka.pods :as pods])
(pods/load-pod 'frozenlock/bbolt "0.1.5")

(require '[pod.frozenlock.bbolt :as b])
```

Or declare it in `bb.edn` and just `require` the namespace:

```clojure
{:pods {frozenlock/bbolt {:version "0.1.5"}}}
```

## Namespace

`pod.frozenlock.bbolt`

## Vars

`open` returns a database handle. `begin` and `begin-read` take a handle and
return a transaction ID. Reads also accept a handle for a short snapshot,
except `raw-size`, which requires a transaction. Writes require a transaction.

| var | args | returns |
|---|---|---|
| `version` | — | the pod's version string |
| `open` | `path`, `durable?` | handle |
| `close` | `handle` | `nil` |
| `begin` | `handle` | tx id |
| `begin-read` | `handle` | tx id |
| `commit` | `tx` | `nil` |
| `rollback` | `tx` | `nil` |
| `get` | `tx`, `bucket`, `key` | `[kind payload]` or `nil` |
| `get-many` | `tx`, `bucket`, `keys` | `[[key [kind payload]] ...]` |
| `get-many-paths` | `tx`, `bucket`, `keys`, `paths`, `[project-plain?]` | `[[key [kind payload]] ...]` |
| `get-path` | `tx`, `bucket`, `key`, `field-key` | `[kind payload]` |
| `get-paths` | `tx`, `bucket`, `key`, `field-keys` | `[kind payload]` |
| `raw-size` | `tx`, `bucket`, `key` | stored byte length |
| `put` | `tx`, `bucket`, `key`, `value` | `nil` |
| `put-many` | `tx`, `bucket`, `pairs` | `nil` |
| `put-field` | `tx`, `bucket`, `key`, `field-key`, `blob` | `nil` |
| `set-field` | `tx`, `bucket`, `key`, `field-key`, `blob` | `[status payload]` |
| `delete-field` | `tx`, `bucket`, `key`, `field-key` | `[status payload]` |
| `put-doc` | `tx`, `bucket`, `key`, `keys`, `offsets`, `body` | `nil` |
| `put-doc-many` | `tx`, `bucket`, `[[key keys offsets body] ...]` | `nil` |
| `delete` | `tx`, `bucket`, `key` | `nil` |
| `delete-many` | `tx`, `bucket`, `keys` | `nil` |
| `scan` | `tx`, `bucket`, `from`, `from-excl?`, `to`, `to-excl?`, `limit`, `[reverse?]` | `[[key [kind payload]] ...]` |
| `scan-paths` | `tx`, `bucket`, `from`, `from-excl?`, `to`, `to-excl?`, `limit`, `paths`, `[project-plain?]`, `[reverse?]` | `[[key [kind payload]] ...]` |
| `buckets` | `tx` | bucket names |
| `create-bucket` | `tx`, `bucket` | `nil` |
| `delete-bucket` | `tx`, `bucket` | `nil` |
| `count` | `tx`, `bucket` | integer |
| `stats` | `tx` or `handle` | map |
| `compact` | `handle` | map with `before` and `after` file sizes in bytes |

Keys and values are strings. Keys are ordered bytewise, so a caller that wants
a particular order encodes it into the key. `nil` `from`/`to` means unbounded;
`limit <= 0` means no limit.

`open` defaults to durable commits. Handles sharing a resolved path share
the first open's sync setting. Passing `false` sets bbolt's `NoSync`, which
can cause lost writes **or database corruption** after a crash or power loss.
Use it only for data you can recreate.

`put-doc` takes one `[offset length]` pair per field key, measured in UTF-8
bytes within `body`. Both ends must be character boundaries. For a plain
document, pass `nil` for both keys and offsets. The pod may compress the body
transparently. Invalid write arguments are rejected before changing the
bucket. Roll back a transaction after any failed write.

Scans and multi-key reads build a complete JSON reply in memory. Keep the
result size in mind even when reading compressed values. Multi-row calls
return an error once the accumulated JSON exceeds 1 GiB. For large ranges,
use a positive limit and continue exclusively from the last returned key
(the upper bound for a reverse scan). Keep bulk write transactions bounded
as well. bbolt retains pending values until the transaction ends, even across
multiple RPCs.

### Return shapes

A read returns a `[kind payload]` pair, because a stored value is either a
plain transit document or an envelope whose fields are stored separately:

| kind | payload | meaning |
|---|---|---|
| `"doc"` | the stored string | a plain (small) document, whole |
| `"fields"` | `[[field-key blob] ...]` | an envelope, one entry per stored field |
| `"field"` | one blob | `get-path` found the requested field |
| `"missing"` | `""` | `get-path` found no such field |
| `"nodoc"` | `""` | `get-path` found no such document |

`get` and `get-many` return `"doc"` or `"fields"`; `get-path` returns
`"field"`, `"doc"`, `"missing"` or `"nodoc"`. `"missing"` and `"nodoc"` are
kept apart because they call for different fallbacks: a missing field still
has a document to read, a missing document does not.

Supply independently decodable Transit blobs for envelope fields.
`get-paths`, `get-many-paths` and `scan-paths` select top-level fields and
preserve nested values. Successful projections return `["fields" pairs]`.
Plain documents fall back to `["doc" blob]` when projection is disabled,
the shape is unsupported, or a Transit cache reference may require context
from another field. Passing an empty field list to `get-paths` requests the
whole value. The bulk variants can return an empty field list.

## Compaction

`compact` rewrites the database into a fresh file and swaps it in, reclaiming
the pages freed by deletes — bbolt reuses freed pages but never shrinks its
file. It is a full rewrite, so it costs time and disk proportional to the
database, not to what was freed:

| database | compaction |
|---|---|
| 1 MB | ~26 ms |
| 100 MB | ~0.5 s |
| 1 GB | ~5.6 s |
| 10 GB | ~56 s |

Allow free space for a second copy plus filesystem and bbolt overhead.
The copy commits roughly every 64 MiB of stored keys and values. Larger
individual records, page allocations, freelists and mapped pages can raise
peak memory above this threshold.

Compaction waits for the database's writer slot. Other databases remain
available. Reads can continue during copying. The final swap waits for active
operations and rolls back open snapshots on that database. Finish transactions
before requesting maintenance. Never call `compact` while holding its writer.

The destination is a unique file in the resolved database directory. It is
synced before replacement, even with `NoSync`. On Unix the pod also syncs
the parent directory. Hard-linked databases cannot be compacted. Keep other
processes from opening or changing the database during maintenance, since
the bbolt file lock is released between close and reopen. Windows can reject
replacement if another process holds an incompatible file handle.

After a swap error, the pod tries to reopen the surviving database for all
shared handles. If that fails, it invalidates those handles. Reopen the path
after resolving the reported error.

## Transactions

`begin` takes bbolt's single writer slot. `begin-read` takes a read-only
snapshot without taking that slot. Lazy IDs (`handle:N` for writes,
`handle:rN` for reads) start on first use. Use a fresh ID per transaction.
Calls on one transaction are serialized. Wait for their results before
committing or rolling back.

Always finish transactions promptly. An abandoned writer blocks later writers.
A long-running snapshot can hold old pages and delay a writer that needs to
grow and remap the file. New readers can also wait during remapping. Avoid
waiting for a write to finish while holding a snapshot it may need released.

## Document envelopes & compression

A stored value is one of:

- **Plain value** (small documents `< 128 B` or incompressible), stored raw.
- **`PBZ1` compressed plain value** (`>= 128 B` plain values): `"PBZ1" [uvarint origLen] [zstd bytes]` when zstd shrinks the payload.
- **`PBB2` envelope** (current format): compact varint header with implicit sequential offsets, a shared zstd-compressed block for small fields (`< 256 B`), independently compressed large fields (`>= 256 B`), and raw binary storage (`envFlagBinary`) for Transit `byte[]` fields (`"\"~b<base64>\""`) to avoid Base64's `+33%` size inflation.

```
envelope := "PBB2" [uvarint headerLen] [header] [smallComp] [body...]
header   := [uvarint count] [uvarint smallCompLen] ([u8 smallCodec] if smallCompLen > 0)
            count * { [uvarint keyLen] [key] [u8 flags] [uvarint len] ([uvarint origLen] if flate) }
```

Envelopes written under the earlier `PBB1` and `DRS1` markers still decode
transparently (and upgrade to `PBB2` on mutation).

Plain strings with invalid envelope headers are returned as plain values.
Valid binary storage headers are reserved, so avoid using complete encoded
envelopes as opaque strings. Large fields use zstd at
`SpeedBetterCompression` with automatic framing and a flate fallback.
Older single-segment zstd frames remain readable. The per-value byte limit
is bbolt's `2^31 - 2`, subject to protocol framing and available memory.
New and compacted databases use 8 KiB pages. The normal allocation increment
is 1 MiB and compaction uses 64 KiB. On Windows the physical file can grow
to match the memory mapping.

The envelope is what makes multi-MB documents cheap to read:

| operation | 5 MB document |
|---|---|
| `get` (whole document) | ~43 ms |
| `get-path` (one field) | ~0.6 ms |
| `get-paths` (projection) | ~0.7 ms |
| `put-field` (update one field) | ~2.5 ms |
| `scan-paths` (projected scan) | ~1.5 ms for 20 MB |

## Build and test

```sh
go build -o pod-frozenlock-bbolt .
script/test
```

`script/test` builds the binary, runs the Go tests (which call the internals
directly), then runs `test/script.clj`, which loads the built binary as a pod
and exercises it over bencode. The second half checks the advertised vars and exercises real
Babashka calls. Use `go test -race ./...` for concurrency checks.

## Versioning

The pod follows [semver](https://semver.org). The version appears in three
places, which must be bumped together:

- the `version` constant in `main.go`, reported by the `version` var
- the git tag (`v0.1.0`)
- the pod-registry manifest

A client that depends on a specific var set should check `version` at load time
rather than assume the pod on `PATH` matches.

## License

Copyright © 2026 frozenlock

Distributed under the Eclipse Public License 2.0 (see `LICENSE`).
