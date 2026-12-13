package main

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"testing"
	"time"
)

// marshalRef encodes v the way the pod used to: json.Marshal over the
// []interface{} tree that valuePayload builds. HTML escaping is off so the
// comparison is against the same escaping rules appendJSONString uses.
func marshalRef(t *testing.T, v interface{}) string {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		t.Fatalf("marshal ref: %v", err)
	}
	return string(bytes.TrimRight(buf.Bytes(), "\n"))
}

func mustPayload(t *testing.T, v []byte) interface{} {
	t.Helper()
	p, err := valuePayload(v)
	if err != nil {
		t.Fatalf("valuePayload: %v", err)
	}
	return p
}

// envelopeFor builds a stored PBB2 value from field key -> raw transit JSON.
func envelopeFor(t *testing.T, fields [][2]string) []byte {
	t.Helper()
	items := make([]rawEnvField, 0, len(fields))
	for _, kv := range fields {
		items = append(items, rawEnvField{key: kv[0], blob: []byte(kv[1])})
	}
	env, err := encodeEnvelopeV2(items)
	if err != nil {
		panic(err)
	}
	return env
}

func TestAppendValueJSONMatchesMarshal(t *testing.T) {
	plain := [][]byte{
		[]byte(`{"~:id":"u1","~:name":"Person 1"}`),
		[]byte(`plain`),
		[]byte(``),
		[]byte("quotes \" and \\ backslash"),
		[]byte("newline\ntab\tcr\rbackspace\bformfeed\f"),
		[]byte("control \x00\x01\x1f"),
		[]byte("unicode héllo 世界 🎉"),
		[]byte("html <b>&</b>"),
	}
	for _, v := range plain {
		want := marshalRef(t, mustPayload(t, v))
		got, err := appendValueJSON(nil, v)
		if err != nil {
			t.Fatalf("appendValueJSON(%q): %v", v, err)
		}
		if string(got) != want {
			t.Errorf("plain %q:\n got %s\nwant %s", v, got, want)
		}
	}

	envs := [][][2]string{
		{{"~:id", `"u1"`}, {"~:name", `"Person 1"`}},
		{{"~:body", `"` + string(bytes.Repeat([]byte("abcdefgh"), 100)) + `"`}},
		{{"~:a", `1`}, {"~:b", `"two"`}, {"~:c", `[1 2 3]`}},
		{{"~:weird\"key", `"v"`}},
	}
	for _, fs := range envs {
		v := envelopeFor(t, fs)
		want := marshalRef(t, mustPayload(t, v))
		got, err := appendValueJSON(nil, v)
		if err != nil {
			t.Fatalf("appendValueJSON(env): %v", err)
		}
		if string(got) != want {
			t.Errorf("envelope %v:\n got %s\nwant %s", fs, got, want)
		}
	}
}

func TestAppendProjectedJSONMatchesMarshal(t *testing.T) {
	v := envelopeFor(t, [][2]string{
		{"~:id", `"u1"`},
		{"~:name", `"Person 1"`},
		{"~:body", `"` + string(bytes.Repeat([]byte("xyz"), 200)) + `"`},
	})
	// Order follows `wants`; a missing key is skipped.
	for _, wants := range [][]string{
		{"~:id"},
		{"~:name", "~:id"},
		{"~:body", "~:missing", "~:id"},
		{"~:missing"},
		{},
	} {
		// Reference: the old projectValue, rebuilt here.
		env, err := parseEnvelope(v)
		if err != nil {
			t.Fatal(err)
		}
		byKey := map[string]envField{}
		for _, f := range env.fields {
			byKey[f.key] = f
		}
		out := make([]interface{}, 0, len(wants))
		for _, w := range wants {
			f, ok := byKey[w]
			if !ok {
				continue
			}
			blob, err := env.fieldBytes(f)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, []interface{}{w, string(blob)})
		}
		want := marshalRef(t, []interface{}{"fields", out})

		envB, plainB := projectKeys(wants)
		got, err := appendProjectedJSON(nil, v, wants, envB, plainB, true)
		if err != nil {
			t.Fatalf("appendProjectedJSON(%v): %v", wants, err)
		}
		if string(got) != want {
			t.Errorf("wants %v:\n got %s\nwant %s", wants, got, want)
		}
	}
}

// A plain (non-envelope) value is projected at the JSON level too: small
// documents are stored as one transit value, and shipping the whole thing to
// return one field is what made `:only` useless for them.
func TestAppendProjectedJSONPlainValue(t *testing.T) {
	// A transit :json map is ["^ ",k,v,...]; the adapter sends keys as
	// (encode k), so a keyword arrives tagged.
	v := []byte(`["^ ","~:id","u1","~:name","Person 1","~:n",7]`)
	wants := []string{`["~#'","~:id"]`, `["~#'","~:n"]`, `["~#'","~:missing"]`}
	envB, plainB := projectKeys(wants)
	got, err := appendProjectedJSON(nil, v, wants, envB, plainB, true)
	if err != nil {
		t.Fatal(err)
	}
	want := `["fields",[["[\"~#'\",\"~:id\"]","\"u1\""],["[\"~#'\",\"~:n\"]","7"]]]`
	if string(got) != want {
		t.Errorf("got %s want %s", got, want)
	}
	// Each projected blob must be a complete transit value on its own.
	var parsed []interface{}
	if err := json.Unmarshal(got, &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	fields := parsed[1].([]interface{})
	for _, f := range fields {
		pair := f.([]interface{})
		var back interface{}
		if err := json.Unmarshal([]byte(pair[1].(string)), &back); err != nil {
			t.Errorf("blob %q is not standalone JSON: %v", pair[1], err)
		}
	}
}

// A value that is not a JSON object cannot be projected; it must come back
// whole rather than being dropped.
func TestAppendProjectedJSONNonObject(t *testing.T) {
	for _, v := range []string{`"just a string"`, `[1,2,3]`, `not json at all`} {
		envB, plainB := projectKeys([]string{`["~#'","~:id"]`})
		got, err := appendProjectedJSON(nil, []byte(v), []string{`["~#'","~:id"]`}, envB, plainB, true)
		if err != nil {
			t.Fatal(err)
		}
		want := marshalRef(t, mustPayload(t, []byte(v)))
		if string(got) != want {
			t.Errorf("%q: got %s want %s", v, got, want)
		}
	}
}

func TestAppendJSONStringRoundTrip(t *testing.T) {
	for _, s := range []string{
		"", "abc", `"`, `\`, "\n", "\x00", "héllo 世界", "<&>",
		string(bytes.Repeat([]byte("a"), 1000)),
	} {
		got := appendJSONString(nil, []byte(s))
		var back string
		if err := json.Unmarshal(got, &back); err != nil {
			t.Fatalf("unmarshal %s: %v", got, err)
		}
		if back != s {
			t.Errorf("round trip: got %q want %q", back, s)
		}
	}
}

func BenchmarkProjectPlainJSON(b *testing.B) {
	v := []byte(`["^ ","~:id","u500","~:name","Person 500","~:email","p500@x.com","~:age",38,"~:tags",["a","b","c"],"~:address",["^ ","~:street","500 Main St","~:city","Springfield","~:zip","12345"]]`)
	_, plain := projectKeys([]string{`["~#'","~:id"]`})
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, ok := projectPlainJSON(nil, v, []string{`["~#'","~:id"]`}, plain); !ok {
			b.Fatal("not projected")
		}
	}
}

func BenchmarkValuePayloadPlain(b *testing.B) {
	v := []byte(`["^ ","~:id","u500","~:name","Person 500","~:email","p500@x.com","~:age",38,"~:tags",["a","b","c"],"~:address",["^ ","~:street","500 Main St","~:city","Springfield","~:zip","12345"]]`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := appendValueJSON(nil, v); err != nil {
			b.Fatal(err)
		}
	}
}

// The hand-rolled scanner must agree with the document on every shape a
// transit document can take.
//
// A transit :json map is the ARRAY ["^ ",k,v,...] - not an object. The adapter
// sends keys as `(encode k)`, so a keyword arrives as ["~#'","~:id"] while the
// key INSIDE the map is "~:id". Both forms matter: the first is what the
// caller asks for, the second is what the document holds.
func TestProjectPlainJSONMatchesUnmarshal(t *testing.T) {
	docs := []struct {
		transit string
		want    map[string]string // caller's key form -> the raw JSON text
	}{
		{`["^ "]`, map[string]string{}},
		{`["^ ","~:id","u1"]`, map[string]string{`["~#'","~:id"]`: `"u1"`}},
		{`["^ ","~:id","u1","~:n",7]`, map[string]string{`["~#'","~:id"]`: `"u1"`, `["~#'","~:n"]`: `7`}},
		{`["^ ","~:id","u1","~:tags",["a","b"],"~:address",["^ ","~:city","S","~:zip","1"]]`,
			map[string]string{
				`["~#'","~:id"]`:      `"u1"`,
				`["~#'","~:tags"]`:    `["a","b"]`,
				`["~#'","~:address"]`: `["^ ","~:city","S","~:zip","1"]`,
			}},
		{`["^ ","~:s","has \"quotes\" and \\ backslash"]`,
			map[string]string{`["~#'","~:s"]`: `"has \"quotes\" and \\ backslash"`}},
		{`["^ ","~:s","brace } and comma , inside"]`,
			map[string]string{`["~#'","~:s"]`: `"brace } and comma , inside"`}},
		{`["^ ","~:s","[not an array]"]`, map[string]string{`["~#'","~:s"]`: `"[not an array]"`}},
		{`["^ ","~:n",-1.5e10,"~:b",true,"~:z",null]`,
			map[string]string{`["~#'","~:n"]`: `-1.5e10`, `["~#'","~:b"]`: `true`, `["~#'","~:z"]`: `null`}},
		{`["^ ","~:empty",["^ "],"~:earr",[]]`,
			map[string]string{`["~#'","~:empty"]`: `["^ "]`, `["~#'","~:earr"]`: `[]`}},
		{`["^ ","~:deep",["^ ","a",["^ ","b",["^ ","c",[1,["^ ","d","}"]]]]]]`,
			map[string]string{`["~#'","~:deep"]`: `["^ ","a",["^ ","b",["^ ","c",[1,["^ ","d","}"]]]]]`}},
		{`["^ ","~:unicode","héllo 世界 🎉"]`,
			map[string]string{`["~#'","~:unicode"]`: `"héllo 世界 🎉"`}},
		// A string key: the adapter sends the tagged form, the map holds the
		// bare text.
		{`["^ ","id","u1","~:n",7]`, map[string]string{`["~#'","id"]`: `"u1"`, `["~#'","~:n"]`: `7`}},
	}
	wants := []string{
		`["~#'","~:id"]`, `["~#'","~:n"]`, `["~#'","~:s"]`, `["~#'","~:tags"]`,
		`["~#'","~:address"]`, `["~#'","~:empty"]`, `["~#'","~:earr"]`,
		`["~#'","~:unicode"]`, `["~#'","~:b"]`, `["~#'","~:z"]`,
		`["~#'","~:deep"]`, `["~#'","~:missing"]`, `["~#'","id"]`,
	}
	_, plain := projectKeys(wants)
	wanted := map[string]bool{}
	for _, w := range wants {
		wanted[w] = true
	}
	for _, d := range docs {
		got, ok := projectPlainJSON(nil, []byte(d.transit), wants, plain)
		if !ok {
			t.Fatalf("%s: not projected", d.transit)
		}
		var parsed []interface{}
		if err := json.Unmarshal(got, &parsed); err != nil {
			t.Fatalf("%s: output not JSON: %v (%s)", d.transit, err, got)
		}
		seen := map[string]string{}
		for _, f := range parsed[1].([]interface{}) {
			pair := f.([]interface{})
			seen[pair[0].(string)] = pair[1].(string)
		}
		// Exactly the wanted keys the document has, with their exact text.
		expect := map[string]string{}
		for k, v := range d.want {
			if wanted[k] {
				expect[k] = v
			}
		}
		if !reflect.DeepEqual(seen, expect) {
			t.Errorf("%s:\n got %v\nwant %v", d.transit, seen, expect)
		}
	}
}

func TestProjectPlainJSONRejectsNonObjects(t *testing.T) {
	for _, v := range []string{``, `[]`, `"s"`, `7`, `null`, `[`, `["^ "`, `["^ ","a"]`, `["^ ","a",]`} {
		_, plain := projectKeys([]string{"a"})
		if _, ok := projectPlainJSON(nil, []byte(v), []string{"a"}, plain); ok {
			t.Errorf("%q: expected rejection", v)
		}
	}
}

// --- envelope detection and header bounds ----------------------------------

// A value that merely starts with the magic is a plain document, not an
// envelope: `put` stores opaque strings, so a caller may store "PBB1..." and
// must get it back unchanged.
func TestPlainValueStartingWithMagicIsNotAnEnvelope(t *testing.T) {
	for _, v := range [][]byte{
		[]byte("PBB2abcd"),
		[]byte("PBB2"),
		[]byte("PBB2\x00\x00"),
		[]byte("PBB1abcd"),
		[]byte("PBB1"),
		[]byte("PBB1\x00\x00\x00\x00"),
		[]byte("DRS1abcd"),
		[]byte("PBZ1notcompressed"),
	} {
		env, ok := envelopeOf(v)
		if ok {
			t.Errorf("envelopeOf(%q) = ok, want plain", v)
		}
		if env != nil {
			t.Errorf("envelopeOf(%q) returned env for a plain value", v)
		}
		got, err := valuePayload(v)
		if err != nil {
			t.Fatalf("valuePayload(%q): %v", v, err)
		}
		want := []interface{}{"doc", string(v)}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("valuePayload(%q) = %v, want %v", v, got, want)
		}
	}
}

// Envelopes written with legacy PBB1 and DRS1 markers still decode.
func TestLegacyMagicStillDecodes(t *testing.T) {
	fields := []envField{{key: "~:name", off: 0, length: 5, origLen: 5, flags: 0}}
	body := []byte("hello")

	v1, err := buildEnvelopeV1(fields, body)
	if err != nil {
		t.Fatalf("buildEnvelopeV1: %v", err)
	}
	v2 := envelopeFor(t, [][2]string{{"~:name", "hello"}})
	if !bytes.Equal(v2[:4], envMagicV2) {
		t.Fatalf("new envelopes must use PBB2, got %q", v2[:4])
	}

	want := []interface{}{"fields", []interface{}{[]interface{}{"~:name", "hello"}}}
	for _, raw := range [][]byte{v1, append([]byte("DRS1"), v1[4:]...), v2} {
		got, err := valuePayload(raw)
		if err != nil {
			t.Fatalf("valuePayload(%q): %v", raw[:4], err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%q envelope = %v, want %v", raw[:4], got, want)
		}
	}
}

// The header caps the field count and each key length at 65535.
func TestBuildEnvelopeRejectsUnrepresentableHeaders(t *testing.T) {
	t.Run("too many fields", func(t *testing.T) {
		items := make([]rawEnvField, 0x10000)
		for i := range items {
			items[i] = rawEnvField{key: "k", blob: []byte("x")}
		}
		if _, err := encodeEnvelopeV2(items); err == nil {
			t.Fatal("encodeEnvelopeV2 accepted 65536 fields")
		}
	})

	t.Run("field key too long", func(t *testing.T) {
		items := []rawEnvField{{key: string(bytes.Repeat([]byte("k"), 0x10000)), blob: []byte("x")}}
		if _, err := encodeEnvelopeV2(items); err == nil {
			t.Fatal("encodeEnvelopeV2 accepted a 65536-byte key")
		}
	})

	t.Run("at the limit is fine", func(t *testing.T) {
		items := make([]rawEnvField, 0xFFFF)
		for i := range items {
			items[i] = rawEnvField{key: "k", blob: []byte("x")}
		}
		env, err := encodeEnvelopeV2(items)
		if err != nil {
			t.Fatalf("encodeEnvelopeV2 at the limit: %v", err)
		}
		got, ok := envelopeOf(env)
		if !ok {
			t.Fatal("envelope at the limit did not parse")
		}
		if len(got.fields) != 0xFFFF {
			t.Fatalf("round-tripped %d fields, want %d", len(got.fields), 0xFFFF)
		}
	})
}

// A write that commits while a compaction is running must survive it: the copy
// reads a snapshot and the file is then swapped in wholesale, so without
// exclusion the write would be discarded.
func TestCompactionKeepsConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/compact.db"

	p := newPod()
	h, err := p.open([]interface{}{path})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	// Enough data that the copy takes long enough to race against.
	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	blob := string(bytes.Repeat([]byte("x"), 200))
	for i := 0; i < 20000; i++ {
		if _, err := p.invoke("put", []interface{}{tx, "bulk", fmt.Sprintf("k%06d", i), blob}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if _, err := p.finish([]interface{}{tx}, true); err != nil {
		t.Fatalf("commit: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := p.compact([]interface{}{h})
		done <- err
	}()

	time.Sleep(5 * time.Millisecond) // let the copy start

	tx, err = p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin during compaction: %v", err)
	}
	if _, err := p.invoke("put", []interface{}{tx, "kv", "during", "kept"}); err != nil {
		t.Fatalf("put during compaction: %v", err)
	}
	if _, err := p.finish([]interface{}{tx}, true); err != nil {
		t.Fatalf("commit during compaction: %v", err)
	}

	if err := <-done; err != nil {
		t.Fatalf("compact: %v", err)
	}

	tx, err = p.begin([]interface{}{h}, false)
	if err != nil {
		t.Fatalf("begin read: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	got, err := p.invoke("get", []interface{}{tx, "kv", "during"})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got == nil {
		t.Fatal("a write committed during compaction was lost")
	}
}

func TestFinishBeforeBeginLeavesNoTransaction(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/tombstone.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	// Hold the writer slot so the lazy begin below blocks in the pod.
	blocker, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin blocker: %v", err)
	}

	id := fmt.Sprintf("%s:1", h)
	done := make(chan error, 1)
	go func() {
		_, err := p.invoke("count", []interface{}{id, "b"})
		done <- err
	}()

	// Wait until the begin is counted as pending.
	pending := false
	for i := 0; i < 2000; i++ {
		p.mu.Lock()
		r := p.txs[id]
		pendingStart := r != nil && !r.started
		p.mu.Unlock()
		if pendingStart {
			pending = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !pending {
		t.Fatal("the begin never became pending")
	}

	// The client gives up while its first operation waits.
	if _, err := p.finish([]interface{}{id}, false); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	// Free the slot: the begin must not register a transaction nobody
	// finishes, which would take bbolt's single writer slot for good.
	if _, err := p.finish([]interface{}{blocker}, true); err != nil {
		t.Fatalf("commit blocker: %v", err)
	}
	if err := <-done; err == nil {
		t.Fatal("tx on a finished-before-begin id should fail")
	}
	p.mu.Lock()
	_, registered := p.txs[id]
	p.mu.Unlock()
	if registered {
		t.Fatal("the transaction was registered after being finished")
	}

	// And the writer slot is free: a real transaction still works.
	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin after the tombstone: %v", err)
	}
	if _, err := p.invoke("put", []interface{}{tx, "b", "k", "v"}); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := p.finish([]interface{}{tx}, true); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// setField must append a field that is not there and replace one that is,
// without the caller having to know which - that is the whole point of it
// over put-field.
func TestSetFieldUpserts(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/setfield.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	env := envelopeFor(t, [][2]string{{"a", `"one"`}, {"b", `"two"`}})
	if _, err := putStored(t, p, tx, "k1", env); err != nil {
		t.Fatalf("put: %v", err)
	}

	status := func(args ...interface{}) string {
		t.Helper()
		r, err := p.invoke("set-field", args)
		if err != nil {
			t.Fatalf("set-field: %v", err)
		}
		return r.([]interface{})[0].(string)
	}

	if got := status(tx, "t", "k1", "a", `"ONE"`); got != "ok" {
		t.Errorf("replace: got %q, want ok", got)
	}
	if got := status(tx, "t", "k1", "c", `"three"`); got != "added" {
		t.Errorf("append: got %q, want added", got)
	}
	if got := status(tx, "t", "nope", "a", `"x"`); got != "nodoc" {
		t.Errorf("missing document: got %q, want nodoc", got)
	}
	if got := status(tx, "t", "k1", "a", `"again"`); got != "ok" {
		t.Errorf("replace after append: got %q, want ok", got)
	}

	// The appended field must be readable, and the replaced one must hold the
	// new value - a status is not evidence.
	for _, want := range [][2]string{{"a", `"again"`}, {"b", `"two"`}, {"c", `"three"`}} {
		r, err := p.invoke("get-path", []interface{}{tx, "t", "k1", want[0]})
		if err != nil {
			t.Fatalf("get-path %s: %v", want[0], err)
		}
		got := r.([]interface{})
		if got[0] != "field" || got[1] != want[1] {
			t.Errorf("field %s: got %v, want [field %s]", want[0], got, want[1])
		}
	}
}

// A plain document is not an envelope, so set-field cannot splice it. It must
// hand the value back rather than make the caller fetch it again.
func TestSetFieldReturnsThePlainDocument(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/setfield-plain.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	plain := `["^ ","~:a","one"]`
	if _, err := p.invoke("put", []interface{}{tx, "t", "k1", plain}); err != nil {
		t.Fatalf("put: %v", err)
	}
	r, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "b", `"two"`})
	if err != nil {
		t.Fatalf("set-field: %v", err)
	}
	got := r.([]interface{})
	if got[0] != "plain" {
		t.Fatalf("status: got %v, want plain", got[0])
	}
	if got[1] != plain {
		t.Errorf("payload: got %q, want the document %q", got[1], plain)
	}
}

// The header stores the field count as a uint16, so an append that would cross
// 65535 must be reported, not thrown - the caller falls back to a plain write.
func TestSetFieldReportsAFullEnvelope(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/setfield-full.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	fields := make([][2]string, 0xFFFF)
	for i := range fields {
		fields[i] = [2]string{fmt.Sprintf("f%05d", i), `1`}
	}
	if _, err := putStored(t, p, tx, "k1", envelopeFor(t, fields)); err != nil {
		t.Fatalf("put: %v", err)
	}
	r, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "overflow", `1`})
	if err != nil {
		t.Fatalf("set-field: %v", err)
	}
	if got := r.([]interface{})[0]; got != "full" {
		t.Errorf("append past the limit: got %v, want full", got)
	}
	// A replace does not change the count, so it must still work.
	r, err = p.invoke("set-field", []interface{}{tx, "t", "k1", "f00000", `2`})
	if err != nil {
		t.Fatalf("set-field replace: %v", err)
	}
	if got := r.([]interface{})[0]; got != "ok" {
		t.Errorf("replace at the limit: got %v, want ok", got)
	}
}

func TestDeleteField(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/deletefield.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	env := envelopeFor(t, [][2]string{{"a", `"one"`}, {"b", `"two"`}, {"c", `"three"`}})
	if _, err := putStored(t, p, tx, "k1", env); err != nil {
		t.Fatalf("put: %v", err)
	}

	status := func(args ...interface{}) string {
		t.Helper()
		r, err := p.invoke("delete-field", args)
		if err != nil {
			t.Fatalf("delete-field: %v", err)
		}
		return r.([]interface{})[0].(string)
	}

	if got := status(tx, "t", "k1", "b"); got != "ok" {
		t.Errorf("delete: got %q, want ok", got)
	}
	if got := status(tx, "t", "k1", "b"); got != "missing" {
		t.Errorf("delete twice: got %q, want missing", got)
	}
	if got := status(tx, "t", "nope", "a"); got != "nodoc" {
		t.Errorf("missing document: got %q, want nodoc", got)
	}

	// The neighbours must survive, and the removed one must be gone.
	for _, want := range [][2]string{{"a", `"one"`}, {"c", `"three"`}} {
		r, err := p.invoke("get-path", []interface{}{tx, "t", "k1", want[0]})
		if err != nil {
			t.Fatalf("get-path %s: %v", want[0], err)
		}
		if got := r.([]interface{}); got[0] != "field" || got[1] != want[1] {
			t.Errorf("field %s: got %v, want [field %s]", want[0], got, want[1])
		}
	}
	r, err := p.invoke("get-path", []interface{}{tx, "t", "k1", "b"})
	if err != nil {
		t.Fatalf("get-path b: %v", err)
	}
	if got := r.([]interface{})[0]; got != "missing" {
		t.Errorf("deleted field: got %v, want missing", got)
	}
}

// plainKeyForm must derive the in-map form for every key transit can write,
// and report nil for anything it cannot - a wrong form silently drops the
// field from a projection.
func TestPlainKeyForm(t *testing.T) {
	cases := []struct{ in, want string }{
		{`["~#'","~:id"]`, "~:id"},
		{`["~#'","~$sym"]`, "~$sym"},
		{`["~#'","id"]`, "id"},
		{`["~#'",""]`, ""}, // exactly two quotes: the empty string key
		{`["~#'","~n1"]`, "~n1"},
		{`["~#'","~f1.0"]`, "~f1.0"},
		{`["~#'",1]`, "~i1"},
		{`["~#'",-7]`, "~i-7"},
		{`["~#'",1.5]`, "~d1.5"},
		{`["~#'",1.0E21]`, "~d1.0E21"},
		{`["~#'",1.0E-5]`, "~d1.0E-5"},
		{`["~#'",-0.0]`, "~d-0.0"},
		{`["~#'",true]`, "~?t"},
		{`["~#'",false]`, "~?f"},
		{`["~#'",null]`, "~_"},
	}
	for _, c := range cases {
		got := plainKeyForm([]byte(c.in))
		if got == nil {
			t.Errorf("plainKeyForm(%s): got nil, want %q", c.in, c.want)
			continue
		}
		if string(got) != c.want {
			t.Errorf("plainKeyForm(%s): got %q, want %q", c.in, got, c.want)
		}
	}
	if got := plainKeyForm([]byte(`nonsense`)); got != nil {
		t.Errorf("plainKeyForm(nonsense): got %q, want nil", got)
	}
}

// --- PBZ1 plain compression, PBB2 small-block & binary, compact tail --------

func TestPlainValueCompression(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/pbz1.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	// Compressible transit map under 2 KB -> stored as PBZ1.
	plain := `["^ ","~:id","u1","~:email","alice@example.com","~:note","` +
		string(bytes.Repeat([]byte("repeated text "), 30)) + `"]`
	if _, err := p.invoke("put", []interface{}{tx, "t", "k1", plain}); err != nil {
		t.Fatalf("put: %v", err)
	}
	rawSz, err := p.invoke("raw-size", []interface{}{tx, "t", "k1"})
	if err != nil {
		t.Fatalf("rawSize: %v", err)
	}
	if rawSz.(int) >= len(plain) {
		t.Fatalf("expected PBZ1 compression: rawSize=%d >= len(plain)=%d", rawSz.(int), len(plain))
	}

	// get returns decompressed doc.
	gotRaw, err := p.invoke("get", []interface{}{tx, "t", "k1"})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	var gotPair []interface{}
	if err := json.Unmarshal([]byte(gotRaw.(rawJSON)), &gotPair); err != nil {
		t.Fatalf("unmarshal get: %v", err)
	}
	if gotPair[0] != "doc" || gotPair[1] != plain {
		t.Errorf("get mismatch: got %v", gotPair)
	}

	// getPaths projects the compressed plain doc cleanly.
	projRaw, err := p.invoke("get-paths", []interface{}{tx, "t", "k1", []interface{}{`["~#'","~:email"]`}})
	if err != nil {
		t.Fatalf("getPaths: %v", err)
	}
	wantProj := `["fields",[["[\"~#'\",\"~:email\"]","\"alice@example.com\""]]]`
	if string(projRaw.(rawJSON)) != wantProj {
		t.Errorf("getPaths: got %s, want %s", projRaw, wantProj)
	}

	// setField on a compressed plain doc hands back the decompressed plain doc.
	sf, err := p.invoke("set-field", []interface{}{tx, "t", "k1", `["~#'","~:x"]`, "1"})
	if err != nil {
		t.Fatalf("setField: %v", err)
	}
	if sfp := sf.([]interface{}); sfp[0] != "plain" || sfp[1] != plain {
		t.Errorf("setField plain: got %v", sfp)
	}

	// Literal string starting with "PBZ1" round-trips unchanged.
	lit := "PBZ1" + string(bytes.Repeat([]byte("literal-payload-"), 20))
	if _, err := p.invoke("put", []interface{}{tx, "t", "lit", lit}); err != nil {
		t.Fatalf("put lit: %v", err)
	}
	litRaw, err := p.invoke("get", []interface{}{tx, "t", "lit"})
	if err != nil {
		t.Fatalf("get lit: %v", err)
	}
	var litPair []interface{}
	if err := json.Unmarshal([]byte(litRaw.(rawJSON)), &litPair); err != nil {
		t.Fatalf("unmarshal lit: %v", err)
	}
	if litPair[1] != lit {
		t.Errorf("literal PBZ1 corrupted: got %q, want %q", litPair[1], lit)
	}
}

func TestEnvelopeV2SmallBlockAndTransitions(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/pbb2.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	large1 := `"` + string(bytes.Repeat([]byte("LARGE-BODY-1-"), 80)) + `"`
	large2 := `"` + string(bytes.Repeat([]byte("LARGE-BODY-2-"), 80)) + `"`
	fields := [][2]string{
		{"~:a", `"small-alpha-value"`},
		{"~:b", `"small-beta-value"`},
		{"~:c", `"small-gamma-value"`},
		{"~:d", `"small-delta-value"`},
		{"~:e", `"small-epsilon-value"`},
		{"~:f", `"small-zeta-value"`},
		{"~:g", `"small-eta-value"`},
		{"~:h", `"small-theta-value"`},
		{"~:big", large1},
	}
	env := envelopeFor(t, fields)
	parsed, ok := envelopeOf(env)
	if !ok {
		t.Fatal("failed to parse PBB2 envelope")
	}
	if parsed.smallCodec != smallCodecZstd {
		t.Errorf("expected zstd small block, got codec %d", parsed.smallCodec)
	}

	if _, err := putStored(t, p, tx, "k1", env); err != nil {
		t.Fatalf("put: %v", err)
	}

	// Test all four size transitions via setField + deleteField:
	// 1. small -> small
	if _, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "~:a", `"updated-small"`}); err != nil {
		t.Fatalf("small->small: %v", err)
	}
	// 2. small -> large
	if _, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "~:b", large2}); err != nil {
		t.Fatalf("small->large: %v", err)
	}
	// 3. large -> small
	if _, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "~:big", `"shrunk"`}); err != nil {
		t.Fatalf("large->small: %v", err)
	}
	// 4. large -> large (should keep smallComp untouched)
	large3 := `"` + string(bytes.Repeat([]byte("LARGE-BODY-3-"), 90)) + `"`
	if _, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "~:b", large3}); err != nil {
		t.Fatalf("large->large: %v", err)
	}
	// 5. delete small field
	if _, err := p.invoke("delete-field", []interface{}{tx, "t", "k1", "~:c"}); err != nil {
		t.Fatalf("delete small: %v", err)
	}
	// 6. add new small field
	if _, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "~:new", `"added-val"`}); err != nil {
		t.Fatalf("add small: %v", err)
	}

	want := map[string]string{
		"~:a":   `"updated-small"`,
		"~:b":   large3,
		"~:d":   `"small-delta-value"`,
		"~:big": `"shrunk"`,
		"~:new": `"added-val"`,
	}
	for k, w := range want {
		r, err := p.invoke("get-path", []interface{}{tx, "t", "k1", k})
		if err != nil {
			t.Fatalf("getPath(%s): %v", k, err)
		}
		got := r.([]interface{})
		if got[0] != "field" || got[1] != w {
			t.Errorf("field %s: got %v, want [field %s]", k, got, w)
		}
	}
	r, err := p.invoke("get-path", []interface{}{tx, "t", "k1", "~:c"})
	if err != nil {
		t.Fatalf("getPath(~:c): %v", err)
	}
	if r.([]interface{})[0] != "missing" {
		t.Errorf("deleted field ~:c: got %v, want missing", r)
	}
}

func TestEnvelopeV2RawBinaryFields(t *testing.T) {
	// 64 KiB of random (incompressible) bytes, wrapped as Transit :json binary.
	raw := make([]byte, 65536)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	transitBin := `"~b` + base64.StdEncoding.EncodeToString(raw) + `"`
	// Literal string starting with "~b" is escaped in Transit as "~~b...".
	transitEscapedStr := `"~~b` + base64.StdEncoding.EncodeToString(raw[:128]) + `"`

	env := envelopeFor(t, [][2]string{
		{"~:data", transitBin},
		{"~:text", transitEscapedStr},
	})
	// Stored envelope must be dramatically smaller than Base64 (~87 KiB -> ~66 KiB).
	if len(env) >= len(transitBin)-15000 {
		t.Fatalf("binary field still paid Base64 tax: env=%d bytes, base64=%d bytes", len(env), len(transitBin))
	}

	parsed, ok := envelopeOf(env)
	if !ok {
		t.Fatal("failed to parse binary envelope")
	}
	for _, f := range parsed.fields {
		got, err := parsed.fieldBytes(f)
		if err != nil {
			t.Fatalf("fieldBytes(%s): %v", f.key, err)
		}
		switch f.key {
		case "~:data":
			if f.flags&envFlagBinary == 0 {
				t.Errorf("expected envFlagBinary on ~:data")
			}
			if string(got) != transitBin {
				t.Errorf("binary round-trip mismatch (got %d bytes, want %d)", len(got), len(transitBin))
			}
		case "~:text":
			if f.flags&envFlagBinary != 0 {
				t.Errorf("escaped string ~~b must NOT set envFlagBinary")
			}
			if string(got) != transitEscapedStr {
				t.Errorf("escaped string mismatch")
			}
		}
	}
}

func TestLegacyV1EnvelopeMutatesToV2(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/v1-upgrade.db"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{tx}, false) }()

	v1, err := buildEnvelopeV1([]envField{
		{key: "~:a", off: 0, length: 5, origLen: 5, flags: 0},
		{key: "~:b", off: 5, length: 5, origLen: 5, flags: 0},
	}, []byte(`"one""two"`))
	if err != nil {
		t.Fatalf("buildEnvelopeV1: %v", err)
	}
	if _, err := putStored(t, p, tx, "k1", v1); err != nil {
		t.Fatalf("put v1: %v", err)
	}
	if _, err := p.invoke("set-field", []interface{}{tx, "t", "k1", "~:c", `"thr"`}); err != nil {
		t.Fatalf("setField on v1: %v", err)
	}
	for _, kv := range [][2]string{{"~:a", `"one"`}, {"~:b", `"two"`}, {"~:c", `"thr"`}} {
		r, err := p.invoke("get-path", []interface{}{tx, "t", "k1", kv[0]})
		if err != nil {
			t.Fatalf("getPath(%s): %v", kv[0], err)
		}
		if got := r.([]interface{}); got[0] != "field" || got[1] != kv[1] {
			t.Errorf("%s: got %v, want [field %s]", kv[0], got, kv[1])
		}
	}
}

func TestCompactNoLargeZeroTailAndPageSize(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/tail.db", false})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	// Write ~2 MiB of incompressible random values so DB is > 2 MiB.
	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	buf := make([]byte, 2048)
	for i := 0; i < 1000; i++ {
		_, _ = rand.Read(buf)
		val := base64.StdEncoding.EncodeToString(buf)
		if _, err := p.invoke("put", []interface{}{tx, "b", fmt.Sprintf("k%04d", i), val}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if _, err := p.finish([]interface{}{tx}, true); err != nil {
		t.Fatalf("commit: %v", err)
	}

	if _, err := p.compact([]interface{}{h}); err != nil {
		t.Fatalf("compact: %v", err)
	}

	stRaw, err := p.invoke("stats", []interface{}{h})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	st := stRaw.(map[string]interface{})
	fileSz := st["file-size"].(int64)
	txSz := st["tx-size"].(int64)
	tail := fileSz - txSz
	// On Windows, bbolt's mmap() (bolt_windows.go) unconditionally truncates
	// the file to the next power-of-2 mmapSize regardless of AllocSize, so
	// only Unix enforces the tight compactAllocSize tail bound.
	if runtime.GOOS != "windows" && tail > 256*1024 {
		t.Fatalf("compacted file left huge unused tail: file=%d, tx=%d, tail=%d", fileSz, txSz, tail)
	}
	ref, err := p.lookup(h.(string))
	if err != nil {
		t.Fatalf("db: %v", err)
	}
	if ps := ref.db.Info().PageSize; ps != defaultPageSize {
		t.Errorf("page size: got %d, want %d", ps, defaultPageSize)
	}
}

func TestGetManyPathsAndReverseScanAndLazyReadTx(t *testing.T) {
	dir := t.TempDir()
	p := newPod()
	h, err := p.open([]interface{}{dir + "/ops.db", false})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _, _ = p.close([]interface{}{h}) }()

	tx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		env := envelopeFor(t, [][2]string{
			{"~:id", `"` + k + `"`},
			{"~:big", `"` + string(bytes.Repeat([]byte(k), 400)) + `"`},
		})
		if _, err := putStored(t, p, tx, k, env); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	if _, err := p.finish([]interface{}{tx}, true); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Lazy read-only tx (`:r` prefix) does NOT block even while a write tx holds the writer slot.
	wtx, err := p.begin([]interface{}{h}, true)
	if err != nil {
		t.Fatalf("begin write: %v", err)
	}
	defer func() { _, _ = p.finish([]interface{}{wtx}, false) }()

	rtx := fmt.Sprintf("%s:r99", h)
	defer func() { _, _ = p.finish([]interface{}{rtx}, false) }()

	// Reverse scan with bounds.
	revRaw, err := p.invoke("scan", []interface{}{rtx, "t", "b", false, "d", true, 0, true})
	if err != nil {
		t.Fatalf("reverse scan: %v", err)
	}
	var revRows [][]interface{}
	if err := json.Unmarshal([]byte(revRaw.(rawJSON)), &revRows); err != nil {
		t.Fatalf("unmarshal reverse scan: %v", err)
	}
	if len(revRows) != 2 || revRows[0][0] != "c" || revRows[1][0] != "b" {
		t.Errorf("reverse scan [b, d): got %v", revRows)
	}

	// get-many-paths projects only ~:id and skips missing keys.
	gmpRaw, err := p.invoke("get-many-paths", []interface{}{rtx, "t", []interface{}{"d", "missing", "a"}, []interface{}{"~:id"}, true})
	if err != nil {
		t.Fatalf("get-many-paths: %v", err)
	}
	wantGMP := `[["d",["fields",[["~:id","\"d\""]]]],["a",["fields",[["~:id","\"a\""]]]]]`
	if string(gmpRaw.(rawJSON)) != wantGMP {
		t.Errorf("get-many-paths:\n got %s\nwant %s", gmpRaw, wantGMP)
	}
}

func TestProjectPlainJSONVerboseAndTaggedReject(t *testing.T) {
	v := []byte(`{"~:id":"u1","~:data":{"~:paths":{"~#cmap":[["~:tmp"],{"~:filename":"x"},{"~:final"},{"~:filename":"x"}]}},"~:n":7}`)
	wants := []string{`["~#'","~:id"]`, `{"~#'":"~:n"}`, `["~#'","~:data"]`}
	envB, plainB := projectKeys(wants)
	got, err := appendProjectedJSON(nil, v, wants, envB, plainB, true)
	if err != nil {
		t.Fatal(err)
	}
	var parsed []interface{}
	if err := json.Unmarshal(got, &parsed); err != nil {
		t.Fatalf("unmarshal: %v (%s)", err, got)
	}
	if parsed[0] != "fields" {
		t.Fatalf("expected fields, got %v", parsed[0])
	}
	seen := map[string]string{}
	for _, f := range parsed[1].([]interface{}) {
		pair := f.([]interface{})
		seen[pair[0].(string)] = pair[1].(string)
	}
	if seen[`["~#'","~:id"]`] != `"u1"` || seen[`{"~#'":"~:n"}`] != `7` {
		t.Errorf("unexpected projected fields: %v", seen)
	}

	// Tagged transit objects like {"~#cmap":[...]} must NOT be treated as maps.
	tagged := []byte(`{"~#cmap":[["~:a"],1]}`)
	if _, ok := projectPlainJSON(nil, tagged, wants, plainB); ok {
		t.Errorf("projectPlainJSON must reject tagged transit object %s", tagged)
	}
}

func TestEnvelopeV2TopLevelVerboseBinary(t *testing.T) {
	raw := make([]byte, 65536)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	topBin := `{"~#'":"~b` + base64.StdEncoding.EncodeToString(raw) + `"}`
	env := envelopeFor(t, [][2]string{
		{`["~#'","~:data"]`, topBin},
	})
	// Raw 64 KiB + small header must be under 66 KiB (not 87 KiB Base64).
	if len(env) >= 66000 {
		t.Fatalf("expected raw binary storage (<66000 B), got %d B", len(env))
	}
	parsed, ok := envelopeOf(env)
	if !ok {
		t.Fatal("failed to parse envelope")
	}
	f := parsed.fields[0]
	if f.flags&(envFlagBinary|envFlagBinaryTop) != (envFlagBinary | envFlagBinaryTop) {
		t.Fatalf("expected envFlagBinary|envFlagBinaryTop, got flags=0x%x", f.flags)
	}
	got, err := parsed.fieldBytes(f)
	if err != nil {
		t.Fatalf("fieldBytes: %v", err)
	}
	if string(got) != topBin {
		t.Fatalf("top-level binary round-trip mismatch")
	}
}

// Fixtures represent stored binary records, which aren't UTF-8 wire strings.
func putStored(t *testing.T, p *pod, id interface{}, key string, raw []byte) (interface{}, error) {
	t.Helper()
	p.mu.Lock()
	r := p.txs[id.(string)]
	p.mu.Unlock()
	r.use.Lock()
	defer r.use.Unlock()
	return r.put([]interface{}{id, "t", key, string(raw)})
}
