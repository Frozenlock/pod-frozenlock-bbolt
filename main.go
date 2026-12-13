// pod-frozenlock-bbolt: a babashka pod exposing bbolt (an embedded B+tree
// key/value store) as a generic ordered key/value store with transactions.
//
// The pod is deliberately dumb: it stores opaque strings in buckets, keeps
// keys ordered, and gives you ACID transactions. It has no query language -
// filtering, sorting and projection are the caller's business, built on top
// of `scan`.
//
// Protocol: bencode messages on stdin/stdout, JSON payloads.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/zeebo/bencode"
	bolt "go.etcd.io/bbolt"
)

const ns = "pod.frozenlock.bbolt"

// version is the pod's own version, reported by the `version` var so a client
// can check what it is talking to at run time. It is kept in step with the git
// tag and the pod-registry manifest by the release script.
const version = "0.1.5"

// Storage layout tuning:
//   - defaultPageSize = 8 KiB: sweet spot between packing 1-3 KiB documents
//     densely (~88-92% fill vs ~70% on 4 KiB pages) and avoiding large overflow
//     waste on 10-30 KiB documents (half the overflow rounding of 16 KiB pages).
//     Only applies when creating a new file (including compaction); existing
//     4 KiB files stay readable and upgrade automatically on `compact`.
//   - defaultAllocSize = 1 MiB / compactAllocSize = 64 KiB: bbolt's default
//     AllocSize is 16 MiB, which leaves up to 16 MiB of unused zero tail after
//     compaction or on the first write following compaction.
//   - bulkFillPercent = 0.9: fills pages densely on bulk loads (including
//     index backfill batches of 50).
const (
	defaultPageSize  = 8192
	defaultAllocSize = 1024 * 1024
	compactAllocSize = 64 * 1024
	compactTxMaxSize = 64 * 1024 * 1024
	bulkFillPercent  = 0.9
	bulkFillMin      = 32
	// Leave ample headroom for large projected ID scans. Check at row
	// boundaries to avoid silently returning a partial range.
	maxBatchReply = 1 << 30
)

var vars = []string{
	"version",
	"open", "close",
	"begin", "begin-read", "commit", "rollback",
	"get", "get-many", "get-many-paths", "get-path", "get-paths", "raw-size", "put-field", "set-field", "delete-field", "put", "put-doc", "put-doc-many", "put-many", "delete", "delete-many",
	"scan", "scan-paths", "buckets", "create-bucket", "delete-bucket", "count", "stats", "compact",
}

func (p *pod) nextID(prefix string) string {
	return fmt.Sprintf("%s%d", prefix, atomic.AddInt64(&p.seq, 1))
}

// --- message plumbing -------------------------------------------------------

// bufio.Writer is not safe for concurrent use, and every invoke replies from
// its own goroutine, so replies must be serialized.
var writeMu sync.Mutex
var errBatchTooLarge = errors.New("reply exceeds 1 GiB; use a smaller range or key batch")

func writeMsg(w *bufio.Writer, m map[string]interface{}) error {
	writeMu.Lock()
	defer writeMu.Unlock()
	if err := bencode.NewEncoder(w).Encode(m); err != nil {
		return err
	}
	return w.Flush()
}

// rawJSON is a reply payload that is already JSON. `scan` builds its result
// straight into a byte slice instead of a []interface{} tree, which for a
// 100k-document scan saves ~100k inner slices, ~100k string copies and the
// json.Marshal pass over the whole thing.
type rawJSON []byte

func reply(w *bufio.Writer, id string, value interface{}) error {
	if r, ok := value.(rawJSON); ok {
		return replyRaw(w, id, r)
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return replyErr(w, id, err.Error())
	}
	return writeMsg(w, map[string]interface{}{
		"id":     id,
		"value":  string(payload),
		"status": []interface{}{"done"},
	})
}

// replyRaw writes the bencode reply around an already-encoded JSON payload.
// It skips the `string(payload)` copy that writeMsg would make, which matters
// when the payload is tens of megabytes. Keys are written in sorted order, as
// bencode requires.
func replyRaw(w *bufio.Writer, id string, payload []byte) error {
	writeMu.Lock()
	defer writeMu.Unlock()
	w.WriteByte('d')
	writeBencodeString(w, "id")
	writeBencodeString(w, id)
	writeBencodeString(w, "status")
	w.WriteString("l4:donee")
	writeBencodeString(w, "value")
	writeBencodeBytes(w, payload)
	w.WriteByte('e')
	return w.Flush()
}

func writeBencodeString(w *bufio.Writer, s string) {
	w.WriteString(strconv.Itoa(len(s)))
	w.WriteByte(':')
	w.WriteString(s)
}

func writeBencodeBytes(w *bufio.Writer, b []byte) {
	w.WriteString(strconv.Itoa(len(b)))
	w.WriteByte(':')
	w.Write(b)
}

func replyErr(w *bufio.Writer, id string, msg string) error {
	return writeMsg(w, map[string]interface{}{
		"id":         id,
		"ex-message": msg,
		"ex-data":    "{}",
		"status":     []interface{}{"done", "error"},
	})
}

// --- argument helpers -------------------------------------------------------

func str(args []interface{}, i int) string {
	if i >= len(args) || args[i] == nil {
		return ""
	}
	s, _ := args[i].(string)
	return s
}

func optStr(args []interface{}, i int) []byte {
	if i >= len(args) || args[i] == nil {
		return nil
	}
	s, ok := args[i].(string)
	if !ok {
		return nil
	}
	return []byte(s)
}

func num(args []interface{}, i int) int {
	if i >= len(args) || args[i] == nil {
		return 0
	}
	f, _ := args[i].(float64)
	return int(f)
}

func flag(args []interface{}, i int) bool {
	return i < len(args) && args[i] == true
}

// --- key counting -----------------------------------------------------------
//
// A bucket's `Sequence` field holds its number of keys. bbolt has no O(1)
// count of its own: `Bucket.Stats().KeyN` walks the on-disk PAGES, so inside a
// write transaction - where the changes are still in the in-memory node tree -
// it reports the last committed state. A cursor walk is correct but O(n).
//
// The sequence is transactional metadata in the bucket header: it is rolled
// back with the transaction, works for inline buckets, and `bolt.Compact`
// copies it. Nothing else in this pod uses it, so it is reserved for the count.
//
// Every write that can change the KEY SET must go through putKey/delKey.
// `put-field` rewrites one field inside an existing envelope and cannot.

// hasKey reports whether k is present. A cursor Seek, not Get: an empty value
// is a valid value, and Get cannot tell it from a missing key.
func hasKey(b *bolt.Bucket, k []byte) bool {
	ck, _ := b.Cursor().Seek(k)
	return ck != nil && bytes.Equal(ck, k)
}

// putKey writes k/v and bumps the count when k is new.
func putKey(b *bolt.Bucket, k, v []byte) error {
	existed := hasKey(b, k)
	if err := b.Put(k, v); err != nil {
		return err
	}
	if existed {
		return nil
	}
	return b.SetSequence(b.Sequence() + 1)
}

// delKey removes k and drops the count when k was there.
func delKey(b *bolt.Bucket, k []byte) error {
	if !hasKey(b, k) {
		return nil
	}
	if err := b.Delete(k); err != nil {
		return err
	}
	if s := b.Sequence(); s > 0 {
		return b.SetSequence(s - 1)
	}
	return nil
}

func (r *txRec) get(args []interface{}) (interface{}, error) {
	bucket, key := str(args, 1), str(args, 2)
	tx := r.tx
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return nil, nil
	}
	v := b.Get([]byte(key))
	if v == nil {
		return nil, nil
	}
	// Build the JSON directly: for a multi-MB document the []interface{}
	// tree valuePayload builds is one slice and one string copy per field,
	// and json.Marshal then walks it again.
	buf, err := appendValueJSON(nil, v)
	if err != nil {
		return nil, err
	}
	return rawJSON(buf), nil
}

// getMany fetches several keys in one round-trip, in the order asked for.
// Missing keys are skipped. A filtered fetch that projects to the `where`
// fields needs the full documents of the survivors; without this that is one
// RPC per match.
//
//	args: tx bucket keys
func (r *txRec) getMany(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	keys, ok := args[2].([]interface{})
	if !ok {
		return nil, fmt.Errorf("get-many expects a list of keys")
	}
	tx := r.tx
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return []interface{}{}, nil
	}
	buf := make([]byte, 0, 4096)
	buf = append(buf, '[')
	n := 0
	for _, k := range keys {
		ks, ok := k.(string)
		if !ok {
			// A nil key would become "" and be skipped, so `fetch` would
			// silently return fewer documents than it was asked for.
			return nil, fmt.Errorf("get-many: key %d is not a string: %v", n, k)
		}
		v := b.Get([]byte(ks))
		if v == nil {
			continue
		}
		if n > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '[')
		buf = appendJSONString(buf, []byte(ks))
		buf = append(buf, ',')
		var err error
		if buf, err = appendValueJSON(buf, v); err != nil {
			return nil, err
		}
		buf = append(buf, ']')
		n++
		if len(buf)+1 > maxBatchReply {
			return nil, errBatchTooLarge
		}
	}
	buf = append(buf, ']')
	return rawJSON(buf), nil
}

// getManyPaths fetches several keys in one round-trip, projecting each document
// to only its requested top-level fields (mirroring scan-paths). Used by
// indexed fetches with `:only` so multi-MB bodies are never read or shipped.
//
//	args: tx bucket keys paths [project-plain?]
func (r *txRec) getManyPaths(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	if len(args) < 4 {
		return nil, fmt.Errorf("get-many-paths expects 4 arguments")
	}
	keys, ok := args[2].([]interface{})
	if !ok {
		return nil, fmt.Errorf("get-many-paths expects a list of keys")
	}
	wants, ok := args[3].([]interface{})
	if !ok {
		return nil, fmt.Errorf("get-many-paths expects a list of paths")
	}
	pathKeys := make([]string, len(wants))
	for i, w := range wants {
		pathKeys[i], _ = w.(string)
	}
	wantB, plainB := projectKeys(pathKeys)
	projectPlain := true
	if len(args) > 4 {
		projectPlain = flag(args, 4)
	}
	tx := r.tx
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return []interface{}{}, nil
	}
	buf := make([]byte, 0, 4096)
	buf = append(buf, '[')
	n := 0
	for _, k := range keys {
		ks, ok := k.(string)
		if !ok {
			return nil, fmt.Errorf("get-many-paths: key %d is not a string: %v", n, k)
		}
		v := b.Get([]byte(ks))
		if v == nil {
			continue
		}
		if n > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '[')
		buf = appendJSONString(buf, []byte(ks))
		buf = append(buf, ',')
		var err error
		if buf, err = appendProjectedJSON(buf, v, pathKeys, wantB, plainB, projectPlain); err != nil {
			return nil, err
		}
		buf = append(buf, ']')
		n++
		if len(buf)+1 > maxBatchReply {
			return nil, errBatchTooLarge
		}
	}
	buf = append(buf, ']')
	return rawJSON(buf), nil
}

// putDoc stores a document as an envelope: the client sends the concatenated
// field encodings plus their offsets, and the pod compresses each field and
// writes the offset header. One round-trip, and the stored value is smaller
// than the JSON it came from.
//
//	args: tx bucket key keys offsets body
func (r *txRec) putDoc(args []interface{}) (interface{}, error) {
	return r.writeDocs(args, []interface{}{args[2:]})
}

func (r *txRec) putDocMany(args []interface{}) (interface{}, error) {
	return r.writeDocs(args, args[2].([]interface{}))
}

func (r *txRec) writeDocs(args, docs []interface{}) (interface{}, error) {
	b, err := r.tx.CreateBucketIfNotExists([]byte(str(args, 1)))
	if err != nil {
		return nil, err
	}
	r.dirty = true
	if len(docs) >= bulkFillMin {
		b.FillPercent = bulkFillPercent
	}
	for _, doc := range docs {
		rec := doc.([]interface{})
		body := []byte(rec[3].(string))
		var value []byte
		if rec[1] == nil {
			value = packPlain(body)
		} else {
			items, err := documentFields(rec, body)
			if err != nil {
				return nil, err
			}
			value, err = encodeEnvelopeV2(items)
			if err != nil {
				return nil, err
			}
		}
		if err = putKey(b, []byte(rec[0].(string)), value); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// rawSize returns the stored byte length of a value, so tests can assert that
// compression actually shrank it.
func (r *txRec) rawSize(args []interface{}) (interface{}, error) {
	tx := r.tx
	b := tx.Bucket([]byte(str(args, 1)))
	if b == nil {
		return 0, nil
	}
	v := b.Get([]byte(str(args, 2)))
	if v == nil {
		return 0, nil
	}
	return len(v), nil
}

// putField replaces one field of an envelope in place. The other blobs are
// copied as-is (already compressed), so updating a small field of a multi-MB
// document costs one small read and one small compression.
//
//	args: tx bucket key field-key blob
func (r *txRec) putField(args []interface{}) (interface{}, error) {
	tx := r.tx
	r.dirty = true
	b := tx.Bucket([]byte(str(args, 1)))
	if b == nil {
		return nil, fmt.Errorf("no such bucket")
	}
	key := str(args, 2)
	v := b.Get([]byte(key))
	if v == nil {
		return nil, fmt.Errorf("no such document: %s", key)
	}
	env, ok := envelopeOf(v)
	if !ok {
		return nil, fmt.Errorf("document is not an envelope: %s", key)
	}
	want := str(args, 3)
	blob := []byte(str(args, 4))
	out, _, _, err := env.updateField(want, blob, false)
	if err != nil {
		return nil, err
	}
	// The key already exists (the field was found in it), so the count is
	// unchanged; putKey keeps every write on the same path.
	return nil, putKey(b, []byte(key), out)
}

// setField upserts one field of an envelope in place. The other blobs are
// copied as-is (already compressed), so writing a small field of a multi-MB
// document costs one small read and one small compression.
//
// Unlike put-field it does not need the caller to know whether the field is
// already there: appending is the same walk with one extra entry.
//
//	args: tx bucket key field-key blob
//
// Returns [status payload]:
//
//	"ok"     replaced an existing field
//	"added"  appended a new field
//	"nodoc"  no such document, or no such bucket
//	"plain"  the document is not an envelope; payload is the whole value
//	"full"   appending would exceed the header's uint16 limits
func (r *txRec) setField(args []interface{}) (interface{}, error) {
	tx := r.tx
	b := tx.Bucket([]byte(str(args, 1)))
	if b == nil {
		return []interface{}{"nodoc", ""}, nil
	}
	key := str(args, 2)
	v := b.Get([]byte(key))
	if v == nil {
		return []interface{}{"nodoc", ""}, nil
	}
	env, ok := envelopeOf(v)
	if !ok {
		return []interface{}{"plain", string(unpackPlain(v))}, nil
	}
	want := str(args, 3)
	blob := []byte(str(args, 4))
	out, found, full, err := env.updateField(want, blob, true)
	if err != nil {
		return nil, err
	}
	if full {
		return []interface{}{"full", ""}, nil
	}
	r.dirty = true
	if err := putKey(b, []byte(key), out); err != nil {
		return nil, err
	}
	if found {
		return []interface{}{"ok", ""}, nil
	}
	return []interface{}{"added", ""}, nil
}

// deleteField removes one field from an envelope in place, copying the other
// blobs as-is.
//
//	args: tx bucket key field-key
//
// Returns [status payload] with the same statuses as set-field, plus "missing"
// when the document has no such field.
func (r *txRec) deleteField(args []interface{}) (interface{}, error) {
	tx := r.tx
	b := tx.Bucket([]byte(str(args, 1)))
	if b == nil {
		return []interface{}{"nodoc", ""}, nil
	}
	key := str(args, 2)
	v := b.Get([]byte(key))
	if v == nil {
		return []interface{}{"nodoc", ""}, nil
	}
	env, ok := envelopeOf(v)
	if !ok {
		return []interface{}{"plain", string(unpackPlain(v))}, nil
	}
	want := str(args, 3)
	out, found, err := env.removeField(want)
	if err != nil {
		return nil, err
	}
	if !found {
		return []interface{}{"missing", ""}, nil
	}
	r.dirty = true
	if err := putKey(b, []byte(key), out); err != nil {
		return nil, err
	}
	return []interface{}{"ok", ""}, nil
}

// getPath returns one field of a document without touching the rest.
//
//	args: tx bucket key field-key
//
// Returns [kind blob] where kind is "field" (envelope hit), "doc" (the value
// is not an envelope, so the whole document came back), "missing" (the
// document exists but has no such field) or "nodoc" (no such document).
func (r *txRec) getPath(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	tx := r.tx
	return getPathIn(tx, bucket, args)
}

func getPathIn(tx *bolt.Tx, bucket string, args []interface{}) (interface{}, error) {
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return []interface{}{"nodoc", ""}, nil
	}
	v := b.Get([]byte(str(args, 2)))
	if v == nil {
		return []interface{}{"nodoc", ""}, nil
	}
	env, ok := envelopeOf(v)
	if !ok {
		return []interface{}{"doc", string(unpackPlain(v))}, nil
	}
	want := str(args, 3)
	for _, f := range env.fields {
		if f.key != want {
			continue
		}
		blob, err := env.fieldBytes(f)
		if err != nil {
			return nil, err
		}
		return []interface{}{"field", string(blob)}, nil
	}
	return []interface{}{"missing", ""}, nil
}

// getPaths is getPath for several fields in one round-trip, so a projection
// costs one RPC instead of one per path.
//
//	args: tx bucket key field-keys
func (r *txRec) getPaths(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	tx := r.tx
	return getPathsIn(tx, bucket, args)
}

func getPathsIn(tx *bolt.Tx, bucket string, args []interface{}) (interface{}, error) {
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return nil, nil
	}
	v := b.Get([]byte(str(args, 2)))
	if v == nil {
		return nil, nil
	}
	wants, ok := args[3].([]interface{})
	if !ok {
		return nil, fmt.Errorf("get-paths expects a list of keys")
	}
	keys := make([]string, len(wants))
	for i, w := range wants {
		keys[i], _ = w.(string)
	}
	// No projection asked for: send the value whole.
	if len(keys) == 0 {
		return valuePayload(v)
	}
	envB, plainB := projectKeys(keys)
	buf, err := appendProjectedJSON(nil, v, keys, envB, plainB, true)
	if err != nil {
		return nil, err
	}
	return rawJSON(buf), nil
}

func (r *txRec) put(args []interface{}) (interface{}, error) {
	tx := r.tx
	r.dirty = true
	b, err := tx.CreateBucketIfNotExists([]byte(str(args, 1)))
	if err != nil {
		return nil, err
	}
	return nil, putKey(b, []byte(str(args, 2)), packPlain([]byte(str(args, 3))))
}

// putMany writes [[key value] ...] in one round-trip. Bulk loads otherwise pay
// one RPC per document.
func (r *txRec) putMany(args []interface{}) (interface{}, error) {
	tx := r.tx
	r.dirty = true
	b, err := tx.CreateBucketIfNotExists([]byte(str(args, 1)))
	if err != nil {
		return nil, err
	}
	pairs := args[2].([]interface{})
	if len(pairs) >= bulkFillMin {
		b.FillPercent = bulkFillPercent
	}
	for _, pr := range pairs {
		kv := pr.([]interface{})
		k, v := kv[0].(string), kv[1].(string)
		if err := putKey(b, []byte(k), packPlain([]byte(v))); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// deleteMany removes a list of keys in one round-trip.
func (r *txRec) deleteMany(args []interface{}) (interface{}, error) {
	tx := r.tx
	r.dirty = true
	b := tx.Bucket([]byte(str(args, 1)))
	if b == nil {
		return nil, nil
	}
	for _, k := range args[2].([]interface{}) {
		ks := k.(string)
		if err := delKey(b, []byte(ks)); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (r *txRec) del(args []interface{}) (interface{}, error) {
	tx := r.tx
	r.dirty = true
	b := tx.Bucket([]byte(str(args, 1)))
	if b == nil {
		return nil, nil
	}
	return nil, delKey(b, []byte(str(args, 2)))
}

// --- direct JSON encoding ---------------------------------------------------
//
// The scan results are the only replies big enough for the intermediate
// []interface{} tree to matter: one inner slice and one string copy per
// document, then json.Marshal over the whole thing. These helpers append the
// same JSON straight into a byte slice.

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string literal. Bytes >= 0x80 are
// passed through: the payloads are transit JSON, which is valid UTF-8, and
// JSON allows raw UTF-8 in strings.
func appendJSONString(dst, s []byte) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		dst = append(dst, s[start:i]...)
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// appendValueJSON appends the JSON for one stored value, matching what
// json.Marshal(valuePayload(v)) would produce:
//
//	["doc","<transit json>"]        - a plain value
//	["fields",[["key","blob"],...]] - an envelope
func appendValueJSON(dst, v []byte) ([]byte, error) {
	env, ok := envelopeOf(v)
	if !ok {
		dst = append(dst, `["doc",`...)
		dst = appendJSONString(dst, unpackPlain(v))
		return append(dst, ']'), nil
	}
	dst = append(dst, `["fields",[`...)
	for i, f := range env.fields {
		if i > 0 {
			dst = append(dst, ',')
		}
		blob, err := env.fieldBytes(f)
		if err != nil {
			return nil, err
		}
		dst = append(dst, '[')
		dst = appendJSONString(dst, []byte(f.key))
		dst = append(dst, ',')
		dst = appendJSONString(dst, blob)
		dst = append(dst, ']')
	}
	return append(dst, ']', ']'), nil
}

// skipJSONSpace advances past JSON whitespace.
func skipJSONSpace(v []byte, i int) int {
	for i < len(v) {
		switch v[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// skipJSONValue advances past one JSON value starting at i and returns the
// index just past it. Strings are skipped with escape awareness; objects and
// arrays by depth, so a nested `}` or `,` cannot end the value early.
func skipJSONValue(v []byte, i int) (int, bool) {
	n := len(v)
	if i >= n {
		return i, false
	}
	switch v[i] {
	case '"':
		i++
		for i < n {
			switch v[i] {
			case '\\':
				i += 2
			case '"':
				return i + 1, true
			default:
				i++
			}
		}
		return i, false
	case '{', '[':
		depth := 0
		for i < n {
			switch v[i] {
			case '"':
				i++
				for i < n {
					switch v[i] {
					case '\\':
						i += 2
					case '"':
						goto closed
					default:
						i++
					}
				}
				return i, false
			closed:
				i++
			case '{', '[':
				depth++
				i++
			case '}', ']':
				depth--
				i++
				if depth == 0 {
					return i, true
				}
			default:
				i++
			}
		}
		return i, false
	default:
		start := i
		for i < n {
			switch v[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i, i > start
			default:
				i++
			}
		}
		return i, i > start
	}
}

// scanJSONObject walks the top-level members of a JSON object, calling fn with
// each key and its raw value text. It allocates nothing: the key and value are
// slices into v. Returns false when v is not a well-formed object.
func scanJSONObject(v []byte, fn func(key, val []byte)) bool {
	i := skipJSONSpace(v, 0)
	if i >= len(v) || v[i] != '{' {
		return false
	}
	i = skipJSONSpace(v, i+1)
	if i < len(v) && v[i] == '}' {
		return true
	}
	for {
		i = skipJSONSpace(v, i)
		if i >= len(v) || v[i] != '"' {
			return false
		}
		keyStart := i + 1
		i++
		for i < len(v) {
			switch v[i] {
			case '\\':
				i += 2
			case '"':
				goto keyDone
			default:
				i++
			}
		}
		return false
	keyDone:
		key := v[keyStart:i]
		i = skipJSONSpace(v, i+1)
		if i >= len(v) || v[i] != ':' {
			return false
		}
		i = skipJSONSpace(v, i+1)
		valStart := i
		var ok bool
		if i, ok = skipJSONValue(v, i); !ok {
			return false
		}
		fn(key, v[valStart:i])
		i = skipJSONSpace(v, i)
		if i >= len(v) {
			return false
		}
		switch v[i] {
		case ',':
			i++
		case '}':
			return true
		default:
			return false
		}
	}
}

// projectKeys precomputes the byte form of the requested keys. Doing it once
// per scan instead of once per document removes two allocations per document.
//
// Two forms are needed. An envelope stores each field under the key exactly as
// the adapter encoded it. A plain document is one transit value, where the key
// is the bare text inside the map - so `["~#'","~:id"]` becomes `~:id` and the
// JSON string `"id"` becomes `id`.
func projectKeys(wants []string) (env [][]byte, plain [][]byte) {
	env = make([][]byte, len(wants))
	plain = make([][]byte, len(wants))
	for i, w := range wants {
		env[i] = []byte(w)
		plain[i] = plainKeyForm([]byte(w))
	}
	return env, plain
}

// plainKeyForm turns a key as the adapter encodes it into the form transit
// uses INSIDE a map. The adapter sends `(encode k)`, which is always the
// tagged form ["~#'",v]; inside a transit map the key is the bare text:
//
//	["~#'","~:id"]   -> "~:id"    keyword
//	["~#'","~$sym"]  -> "~$sym"   symbol
//	["~#'","id"]     -> "id"      string
//	["~#'","~n1"]    -> "~n1"     big integer
//	["~#'","~f1.0"]  -> "~f1.0"   big decimal
//	["~#'",1]        -> "~i1"     integer
//	["~#'",1.5]      -> "~d1.5"   double
//	["~#'",true]     -> "~?t"     boolean
//	["~#'",false]    -> "~?f"
//	["~#'",null]     -> "~_"      nil
//
// Returns nil when the key has no in-map form, so the caller can send the
// document whole instead of silently dropping the field.
func plainKeyForm(w []byte) []byte {
	const taggedArr = `["~#'",`
	const taggedObj = `{"~#'":`
	var inner []byte
	switch {
	case len(w) > len(taggedArr)+1 && bytes.HasPrefix(w, []byte(taggedArr)) && w[len(w)-1] == ']':
		inner = w[len(taggedArr) : len(w)-1]
	case len(w) > len(taggedObj)+1 && bytes.HasPrefix(w, []byte(taggedObj)) && w[len(w)-1] == '}':
		inner = w[len(taggedObj) : len(w)-1]
	default:
		return nil
	}
	// A quoted inner value is already the in-map text. The length test is
	// `>= 2`, not `> 2`: the empty string key is exactly two quote characters.
	if len(inner) >= 2 && inner[0] == '"' && inner[len(inner)-1] == '"' {
		return inner[1 : len(inner)-1]
	}
	switch string(inner) {
	case "true":
		return []byte("~?t")
	case "false":
		return []byte("~?f")
	case "null":
		return []byte("~_")
	}
	// A number. Transit tags integers with ~i and doubles with ~d; the text is
	// Jackson's, and the adapter's writer produces the same text for the same
	// value - so the in-map key is the tag plus this text verbatim.
	if len(inner) > 0 && (inner[0] == '-' || (inner[0] >= '0' && inner[0] <= '9')) {
		if bytes.ContainsAny(inner, ".eE") {
			return append([]byte("~d"), inner...)
		}
		return append([]byte("~i"), inner...)
	}
	return nil
}

// scanTransitObject walks a transit :json-verbose map (`{k1:v1, k2:v2, ...}`).
// Returns false for tagged values like `{"~#cmap":[...]}` or `{"~#'":...}`,
// which are not string-keyed maps and must be returned whole.
func scanTransitObject(v []byte, i int, fn func(key, val []byte)) bool {
	i = skipJSONSpace(v, i+1)
	if i >= len(v) {
		return false
	}
	if v[i] == '}' {
		return true
	}
	for {
		if i >= len(v) || v[i] != '"' {
			return false
		}
		keyStart := i + 1
		i++
		for i < len(v) {
			switch v[i] {
			case '\\':
				i += 2
			case '"':
				goto objKeyDone
			default:
				i++
			}
		}
		return false
	objKeyDone:
		key := v[keyStart:i]
		// Transit tagged objects (`{"~#cmap":...}`, `{"~#'":...}`, `{"~#set":...}`)
		// are encoded as single-key JSON objects starting with "~#".
		if len(key) >= 2 && key[0] == '~' && key[1] == '#' {
			return false
		}
		i = skipJSONSpace(v, i+1)
		if i >= len(v) || v[i] != ':' {
			return false
		}
		i = skipJSONSpace(v, i+1)
		valStart := i
		var ok bool
		if i, ok = skipJSONValue(v, i); !ok {
			return false
		}
		fn(key, v[valStart:i])
		i = skipJSONSpace(v, i)
		if i >= len(v) {
			return false
		}
		if v[i] == '}' {
			return true
		}
		if v[i] != ',' {
			return false
		}
		i = skipJSONSpace(v, i+1)
	}
}

// scanTransitMap walks either a transit :json-verbose map (`{k1:v1,...}`) or
// a legacy transit :json map (`["^ ",k1,v1,...]`). Keys are JSON strings.
func scanTransitMap(v []byte, fn func(key, val []byte)) bool {
	i := skipJSONSpace(v, 0)
	if i >= len(v) {
		return false
	}
	if v[i] == '{' {
		return scanTransitObject(v, i, fn)
	}
	if v[i] != '[' {
		return false
	}
	i = skipJSONSpace(v, i+1)
	// The "^ " marker that says "this array is a map".
	if i >= len(v) || v[i] != '"' {
		return false
	}
	markerStart := i + 1
	i++
	for i < len(v) && v[i] != '"' {
		if v[i] == '\\' {
			i++
		}
		i++
	}
	if i >= len(v) || string(v[markerStart:i]) != "^ " {
		return false
	}
	i = skipJSONSpace(v, i+1)
	for {
		if i >= len(v) {
			return false
		}
		if v[i] == ']' {
			return true
		}
		if v[i] != ',' {
			return false
		}
		i = skipJSONSpace(v, i+1)
		if i >= len(v) || v[i] != '"' {
			return false
		}
		keyStart := i + 1
		i++
		for i < len(v) {
			switch v[i] {
			case '\\':
				i += 2
			case '"':
				goto keyDone
			default:
				i++
			}
		}
		return false
	keyDone:
		key := v[keyStart:i]
		// Past the closing quote, then the comma that separates the key from
		// its value - the elements of the array are comma-separated.
		i = skipJSONSpace(v, i+1)
		if i >= len(v) || v[i] != ',' {
			return false
		}
		i = skipJSONSpace(v, i+1)
		valStart := i
		var ok bool
		if i, ok = skipJSONValue(v, i); !ok {
			return false
		}
		fn(key, v[valStart:i])
		i = skipJSONSpace(v, i)
	}
}

// projectPlainJSON reduces a plain transit-JSON document to the requested
// keys at the JSON level. Small documents are stored as one transit value, so
// without this a projection ships the whole document and the client decodes
// every field just to keep one.
//
// The scan is hand-rolled rather than json.Unmarshal into a
// map[string]json.RawMessage: that costs ~3us and 27 allocations per document,
// which on a 100k-document scan is more than the client saves by decoding one
// field instead of seven. This is ~0.3us and allocates only the output.
//
// A cached Transit key or value is meaningful only within the original
// document. Include nested references, but ignore the "^ " map marker.
func hasTransitRefs(v []byte) bool {
	for {
		i := bytes.Index(v, []byte(`"^`))
		if i < 0 || i+2 >= len(v) {
			return false
		}
		if v[i+2] != ' ' {
			return true
		}
		v = v[i+2:]
	}
}

func projectPlainJSON(dst, v []byte, wants []string, wantB [][]byte) ([]byte, bool) {
	if len(v) == 0 || (v[0] != '{' && v[0] != '[') || hasTransitRefs(v) {
		return dst, false
	}
	// A key with no in-map form cannot be matched, and skipping it would
	// silently lose the field - so send the document whole instead.
	for _, w := range wantB {
		if w == nil {
			return dst, false
		}
	}
	origLen := len(dst)
	dst = append(dst, `["fields",[`...)
	first := true
	ok := scanTransitMap(v, func(key, val []byte) {
		for i, w := range wantB {
			if !bytes.Equal(key, w) {
				continue
			}
			if !first {
				dst = append(dst, ',')
			}
			first = false
			dst = append(dst, '[')
			// The key as the CALLER encoded it, not the in-map form: the
			// client decodes it as a transit value, and "~:id" is only valid
			// inside a map.
			dst = appendJSONString(dst, []byte(wants[i]))
			dst = append(dst, ',')
			dst = appendJSONString(dst, val)
			dst = append(dst, ']')
			break
		}
	})
	if !ok {
		return dst[:origLen], false
	}
	return append(dst, ']', ']'), true
}

// appendProjectedJSON is appendValueJSON reduced to the requested field keys,
// in the order they were asked for. A missing key is skipped, as projectValue
// does.
func appendProjectedJSON(dst, v []byte, wants []string, wantB, plainB [][]byte, projectPlain bool) ([]byte, error) {
	env, isEnv := envelopeOf(v)
	if !isEnv {
		plain := unpackPlain(v)
		if projectPlain {
			if out, ok := projectPlainJSON(dst, plain, wants, plainB); ok {
				return out, nil
			}
		}
		dst = append(dst, `["doc",`...)
		dst = appendJSONString(dst, plain)
		return append(dst, ']'), nil
	}
	dst = append(dst, `["fields",[`...)
	first := true
	for _, w := range wants {
		for _, f := range env.fields {
			if f.key != w {
				continue
			}
			blob, err := env.fieldBytes(f)
			if err != nil {
				return nil, err
			}
			if !first {
				dst = append(dst, ',')
			}
			first = false
			dst = append(dst, '[')
			dst = appendJSONString(dst, []byte(f.key))
			dst = append(dst, ',')
			dst = appendJSONString(dst, blob)
			dst = append(dst, ']')
			break
		}
	}
	return append(dst, ']', ']'), nil
}

// scan returns [[key value] ...] in key order.
//
//	args: tx bucket from from-exclusive? to to-exclusive? limit
//
// nil from/to means unbounded; limit <= 0 means no limit.
func (r *txRec) scan(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	tx := r.tx
	return scanIn(tx, bucket, args)
}

func scanIn(tx *bolt.Tx, bucket string, args []interface{}) (interface{}, error) {
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return []interface{}{}, nil
	}
	from, to := optStr(args, 2), optStr(args, 4)
	fromExcl, toExcl := flag(args, 3), flag(args, 5)
	limit := num(args, 6)
	reverse := flag(args, 7)

	// Bounds are compared as bytes: `string(k)` per iteration would allocate
	// once per document just to throw it away.
	buf := make([]byte, 0, 4096)
	buf = append(buf, '[')
	n := 0
	c := b.Cursor()
	var k, v []byte
	if reverse {
		if to != nil {
			k, v = c.Seek(to)
			if k == nil {
				k, v = c.Last()
			} else {
				cmp := bytes.Compare(k, to)
				if cmp > 0 || (toExcl && cmp == 0) {
					k, v = c.Prev()
				}
			}
		} else {
			k, v = c.Last()
		}
		for ; k != nil; k, v = c.Prev() {
			if from != nil {
				cmp := bytes.Compare(k, from)
				if cmp < 0 || (fromExcl && cmp == 0) {
					break
				}
			}
			if n > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '[')
			buf = appendJSONString(buf, k)
			buf = append(buf, ',')
			var err error
			if buf, err = appendValueJSON(buf, v); err != nil {
				return nil, err
			}
			buf = append(buf, ']')
			n++
			if len(buf)+1 > maxBatchReply {
				return nil, errBatchTooLarge
			}
			if limit > 0 && n >= limit {
				break
			}
		}
	} else {
		if from != nil {
			k, v = c.Seek(from)
			if fromExcl && k != nil && bytes.Equal(k, from) {
				k, v = c.Next()
			}
		} else {
			k, v = c.First()
		}
		for ; k != nil; k, v = c.Next() {
			if to != nil {
				cmp := bytes.Compare(k, to)
				if cmp > 0 || (toExcl && cmp == 0) {
					break
				}
			}
			if n > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '[')
			buf = appendJSONString(buf, k)
			buf = append(buf, ',')
			var err error
			if buf, err = appendValueJSON(buf, v); err != nil {
				return nil, err
			}
			buf = append(buf, ']')
			n++
			if len(buf)+1 > maxBatchReply {
				return nil, errBatchTooLarge
			}
			if limit > 0 && n >= limit {
				break
			}
		}
	}
	buf = append(buf, ']')
	return rawJSON(buf), nil
}

// scanPaths is scan with a projection: each document comes back as only its
// requested fields, so scanning multi-MB documents doesn't transfer fields
// nobody asked for.
//
//	args: tx bucket from from-exclusive? to to-exclusive? limit paths [project-plain?] [reverse?]
func (r *txRec) scanPaths(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	tx := r.tx
	return scanPathsIn(tx, bucket, args)
}

func scanPathsIn(tx *bolt.Tx, bucket string, args []interface{}) (interface{}, error) {
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return []interface{}{}, nil
	}
	from, to := optStr(args, 2), optStr(args, 4)
	fromExcl, toExcl := flag(args, 3), flag(args, 5)
	limit := num(args, 6)
	if len(args) < 8 {
		return nil, fmt.Errorf("scan-paths expects 8 arguments")
	}
	wants, ok := args[7].([]interface{})
	if !ok {
		return nil, fmt.Errorf("scan-paths expects a list of paths")
	}
	keys := make([]string, len(wants))
	for i, w := range wants {
		keys[i], _ = w.(string)
	}
	wantB, plainB := projectKeys(keys)
	// A plain document is small; projecting it only pays when the caller asked
	// for specific fields. For a bare `where` the client wants whole documents
	// anyway, and returning them whole lets it skip the second round-trip.
	projectPlain := true
	if len(args) > 8 {
		projectPlain = flag(args, 8)
	}
	reverse := flag(args, 9)

	buf := make([]byte, 0, 4096)
	buf = append(buf, '[')
	n := 0
	c := b.Cursor()
	var k, v []byte
	if reverse {
		if to != nil {
			k, v = c.Seek(to)
			if k == nil {
				k, v = c.Last()
			} else {
				cmp := bytes.Compare(k, to)
				if cmp > 0 || (toExcl && cmp == 0) {
					k, v = c.Prev()
				}
			}
		} else {
			k, v = c.Last()
		}
		for ; k != nil; k, v = c.Prev() {
			if from != nil {
				cmp := bytes.Compare(k, from)
				if cmp < 0 || (fromExcl && cmp == 0) {
					break
				}
			}
			if n > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '[')
			buf = appendJSONString(buf, k)
			buf = append(buf, ',')
			var err error
			if buf, err = appendProjectedJSON(buf, v, keys, wantB, plainB, projectPlain); err != nil {
				return nil, err
			}
			buf = append(buf, ']')
			n++
			if len(buf)+1 > maxBatchReply {
				return nil, errBatchTooLarge
			}
			if limit > 0 && n >= limit {
				break
			}
		}
	} else {
		if from != nil {
			k, v = c.Seek(from)
			if fromExcl && k != nil && bytes.Equal(k, from) {
				k, v = c.Next()
			}
		} else {
			k, v = c.First()
		}
		for ; k != nil; k, v = c.Next() {
			if to != nil {
				cmp := bytes.Compare(k, to)
				if cmp > 0 || (toExcl && cmp == 0) {
					break
				}
			}
			if n > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '[')
			buf = appendJSONString(buf, k)
			buf = append(buf, ',')
			var err error
			if buf, err = appendProjectedJSON(buf, v, keys, wantB, plainB, projectPlain); err != nil {
				return nil, err
			}
			buf = append(buf, ']')
			n++
			if len(buf)+1 > maxBatchReply {
				return nil, errBatchTooLarge
			}
			if limit > 0 && n >= limit {
				break
			}
		}
	}
	buf = append(buf, ']')
	return rawJSON(buf), nil
}

func (r *txRec) buckets(args []interface{}) (interface{}, error) {
	tx := r.tx
	out := []string{}
	err := tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
		out = append(out, string(name))
		return nil
	})
	return out, err
}

func (r *txRec) createBucket(args []interface{}) (interface{}, error) {
	tx := r.tx
	// Without this a transaction that only creates a bucket commits as a
	// rollback and the bucket is lost.
	r.dirty = true
	_, err := tx.CreateBucketIfNotExists([]byte(str(args, 1)))
	return nil, err
}

func (r *txRec) deleteBucket(args []interface{}) (interface{}, error) {
	tx := r.tx
	r.dirty = true
	err := tx.DeleteBucket([]byte(str(args, 1)))
	if err == bolt.ErrBucketNotFound {
		return nil, nil
	}
	return nil, err
}

func (r *txRec) count(args []interface{}) (interface{}, error) {
	bucket := str(args, 1)
	tx := r.tx
	b := tx.Bucket([]byte(bucket))
	if b == nil {
		return 0, nil
	}
	// The bucket's sequence field is its key count, maintained by
	// putKey/delKey. `Stats().KeyN` cannot be used: it walks the on-disk
	// pages, so inside a write transaction - where the changes are still
	// in the in-memory node tree - it reports the last committed state.
	// A cursor walk is correct but O(n).
	return b.Sequence(), nil
}

// stats reports how much of the file is actually in use, as opposed to how
// large bbolt has grown it. bbolt reserves space when growing,
// so the file size alone says little about the data.
//
// The argument is a transaction id or a database handle; a handle is what you
// have after a commit, when the transaction is already gone.
func (r *txRec) stats(args []interface{}) (interface{}, error) {
	tx := r.tx
	db := tx.DB()
	s := db.Stats()
	used := tx.Size()
	// How much of the file compaction would reclaim. Three things count:
	// pages on the freelist, pages still pending release, and pages the file
	// grew into but never allocated (the tail past
	// the allocation high-water mark is dead weight). Live pages are what is
	// allocated minus what is free; everything else is reclaimable.
	pageSize := int64(db.Info().PageSize)
	if pageSize <= 0 {
		pageSize = int64(os.Getpagesize())
	}
	size := fileSize(db.Path())
	total := size / pageSize
	allocated := used / pageSize
	free := int64(s.FreePageN + s.PendingPageN)
	live := allocated - free
	if live < 0 {
		live = 0
	}
	ratio := 0.0
	if total > 0 {
		ratio = float64(total-live) / float64(total)
	}
	return map[string]interface{}{
		"tx-size":       used,
		"free-pages":    s.FreePageN,
		"pending-pages": s.PendingPageN,
		"free-alloc":    s.FreeAlloc,
		"free-ratio":    ratio,
		"file-size":     size,
	}, nil
}

// fileSize is the on-disk size, or 0 if the file is gone.
func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// --- dispatch ---------------------------------------------------------------

func (r *txRec) execute(name string, args []interface{}) (interface{}, error) {
	switch name {
	case "get":
		return r.get(args)
	case "get-many":
		return r.getMany(args)
	case "get-many-paths":
		return r.getManyPaths(args)
	case "get-path":
		return r.getPath(args)
	case "raw-size":
		return r.rawSize(args)
	case "get-paths":
		return r.getPaths(args)
	case "put-doc":
		return r.putDoc(args)
	case "put-field":
		return r.putField(args)
	case "set-field":
		return r.setField(args)
	case "delete-field":
		return r.deleteField(args)
	case "put-doc-many":
		return r.putDocMany(args)
	case "put":
		return r.put(args)
	case "put-many":
		return r.putMany(args)
	case "delete":
		return r.del(args)
	case "delete-many":
		return r.deleteMany(args)
	case "scan":
		return r.scan(args)
	case "scan-paths":
		return r.scanPaths(args)
	case "buckets":
		return r.buckets(args)
	case "create-bucket":
		return r.createBucket(args)
	case "delete-bucket":
		return r.deleteBucket(args)
	case "count":
		return r.count(args)
	case "stats":
		return r.stats(args)

	}
	return nil, fmt.Errorf("unknown var: %s", name)
}

func describe() map[string]interface{} {
	vs := make([]interface{}, 0, len(vars))
	for _, v := range vars {
		vs = append(vs, map[string]interface{}{"name": v})
	}
	return map[string]interface{}{
		"format": "json",
		"namespaces": []interface{}{
			map[string]interface{}{"name": ns, "vars": vs},
		},
		"ops": map[string]interface{}{"shutdown": map[string]interface{}{}},
	}
}

func decodeCall(msg map[string]interface{}, p *pod) invocation {
	v, _ := msg["var"].(string)
	name, ok := strings.CutPrefix(v, ns+"/")
	if !ok {
		return failure(fmt.Errorf("unknown var: %s", v))
	}
	argsStr, _ := msg["args"].(string)
	var args []interface{}
	if argsStr != "" {
		if !utf8.ValidString(argsStr) {
			return failure(fmt.Errorf("invalid UTF-8 in arguments"))
		}
		if err := json.Unmarshal([]byte(argsStr), &args); err != nil {
			return failure(fmt.Errorf("bad args: %w", err))
		}
	}
	return p.prepare(name, args)
}

func runCall(call invocation) (val interface{}, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return call()
}

func serve(input io.ReadCloser, output io.Writer) error {
	p := newPod()
	out := bufio.NewWriter(output)
	dec := bencode.NewDecoder(bufio.NewReader(input))
	var workers sync.WaitGroup
	var writeErr error
	failed := make(chan struct{})
	var once sync.Once
	report := func(err error) {
		if err != nil {
			once.Do(func() { writeErr = err; close(failed); _ = input.Close() })
		}
	}
	var readErr error
loop:
	for {
		select {
		case <-failed:
			break loop
		default:
		}
		var msg map[string]interface{}
		before := dec.BytesParsed()
		if err := dec.Decode(&msg); err != nil {
			if errors.Is(err, io.EOF) && dec.BytesParsed() != before {
				err = io.ErrUnexpectedEOF
			}
			if !errors.Is(err, io.EOF) {
				readErr = fmt.Errorf("decoding pod message: %w", err)
			}
			break
		}
		id, _ := msg["id"].(string)
		switch msg["op"] {
		case "describe":
			report(writeMsg(out, describe()))
		case "shutdown":
			break loop
		case "invoke":
			call := decodeCall(msg, p)
			workers.Go(func() {
				val, err := runCall(call)
				if err != nil {
					report(replyErr(out, id, err.Error()))
					return
				}
				report(reply(out, id, val))
			})
		default:
			report(replyErr(out, id, "unknown operation"))
		}
	}
	// Cancel blocked begins and drain active operations before joining workers.
	p.shutdown()
	workers.Wait()
	if writeErr != nil {
		return fmt.Errorf("writing pod reply: %w", writeErr)
	}
	return readErr
}

func main() {
	if err := serve(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
