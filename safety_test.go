package main

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestStrictWrites(t *testing.T) {
	p, h, _ := testStore(t)
	tx := mustCall(t, p, "begin", h)
	mustCall(t, p, "put", tx, "b", "key", "original")
	type list = []interface{}
	invalid := []struct {
		name string
		args list
	}{
		{"put", list{tx, "b", "key"}}, {"put", list{tx, "b", "key", nil}},
		{"put", list{tx, "b", "key", "other", false}}, {"put", list{tx, "b", "key", "\xff"}},
		{"set-field", list{tx, "b", "key", "field", false}}, {"put-field", list{tx, "b", "key", "field"}},
		{"delete-field", list{tx, "b", "key", nil}}, {"delete", list{tx, "b", nil}},
		{"create-bucket", list{tx, nil}}, {"delete-bucket", list{tx, "b", false}},
		{"put-many", list{tx, "b", list{list{"key", "lost"}, list{"bad", nil}}}},
		{"delete-many", list{tx, "b", list{"key", false}}},
		{"put-doc-many", list{tx, "b", list{list{"key", nil, nil, "lost"}, list{"bad", false, false, "ignored"}}}},
		{"put-doc", list{tx, "b", "key", nil, nil, 1}},
	}
	for _, tc := range invalid {
		if _, err := p.invoke(tc.name, tc.args); err == nil {
			t.Errorf("accepted %s %v", tc.name, tc.args)
		}
	}
	for _, pair := range []list{{nil, 0.0}, {0.0, "2"}, {-1.0, 1.0}, {1.5, 1.0}, {0.0, 1.0}, {1.0, 1.0}, {1e290, 0.0}, {0.0, 3.0}} {
		doc := list{"key", list{"field"}, list{pair}, "é"}
		if _, err := p.invoke("put-doc", append(list{tx, "b"}, doc...)); err == nil {
			t.Errorf("accepted %v", pair)
		}
		if _, err := p.invoke("put-doc-many", list{tx, "b", list{doc}}); err == nil {
			t.Errorf("batch accepted %v", pair)
		}
	}
	mustCall(t, p, "put-doc", tx, "b", "valid", list{"field"}, list{list{0.0, 2.0}}, "é")
	mustCall(t, p, "commit", tx)
	if got := mustCall(t, p, "get", h, "b", "key"); string(got.(rawJSON)) != `["doc","original"]` {
		t.Fatal(got)
	}
	if got := mustCall(t, p, "get-path", h, "b", "valid", "field"); got.(list)[1] != "é" {
		t.Fatal(got)
	}
}

func TestZeroLengthFieldRoundTrip(t *testing.T) {
	p, h, _ := testStore(t)
	id := h + ":1"
	mustCall(t, p, "put-doc", id, "b", "doc", []interface{}{"a"}, []interface{}{[]interface{}{0.0, 0.0}}, "")
	mustCall(t, p, "set-field", id, "b", "doc", "b", "x")
	mustCall(t, p, "set-field", id, "b", "doc", "a", "")
	mustCall(t, p, "delete-field", id, "b", "doc", "b")
	mustCall(t, p, "commit", id)
	if got := mustCall(t, p, "get", h, "b", "doc"); string(got.(rawJSON)) != `["fields",[["a",""]]]` {
		t.Fatal(got)
	}
	// An old writer could emit a zero-byte shared block.
	old := []byte("PBB2\x0a\x01\x00\x05empty\x03\x00")
	e, err := parseEnvelope(old)
	if err != nil {
		t.Fatal(err)
	}
	rewritten, _, _, err := e.updateField("sibling", bytes.Repeat([]byte("x"), 1024), true)
	if err != nil {
		t.Fatal(err)
	}
	e, err = parseEnvelope(rewritten)
	if err != nil || e.fields[0].flags != envModeRaw {
		t.Fatalf("old reader cannot read empty field: %v", err)
	}
}

func TestMalformedFieldBounds(t *testing.T) {
	huge := binary.AppendUvarint(nil, ^uint64(0))
	bad := [][]byte{append([]byte("PBB2"), huge...)}
	for _, prefix := range [][]byte{{1, 0, 0, envModeRaw}, {1, 0, 0, envModeFlate, 0}, {1, 1, 0, 0, envModeSmall}} {
		hdr := append(prefix, huge...)
		bad = append(bad, append(binary.AppendUvarint([]byte("PBB2"), uint64(len(hdr))), hdr...))
	}
	legacy, _ := buildEnvelopeV1([]envField{{origLen: ^uint32(0), flags: envModeFlate}}, nil)
	bad = append(bad, legacy, append([]byte("DRS1"), legacy[4:]...))
	for _, raw := range bad {
		if _, err := parseEnvelope(raw); err == nil {
			t.Errorf("accepted %x", raw)
		}
	}
	literal := append(binary.AppendUvarint([]byte("PBZ1"), 1<<30), 1)
	if !bytes.Equal(unpackPlain(literal), literal) {
		t.Fatal("literal changed")
	}
	for _, mode := range []byte{envModeSmall, envModeRaw} {
		f := envField{key: "bad", flags: mode, off: ^uint32(0), length: 2}
		e := parsedEnv{fields: []envField{f, {key: "other", flags: envModeSmall}}}
		if _, err := e.fieldBytes(f); err == nil {
			t.Fatal("read succeeded")
		}
		if _, _, _, err := e.updateField("other", []byte("x"), true); err == nil {
			t.Fatal("update succeeded")
		}
		if _, _, err := e.removeField("other"); err == nil {
			t.Fatal("remove succeeded")
		}
	}
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write([]byte("payload"))
	_ = w.Close()
	e := parsedEnv{body: buf.Bytes()}
	for _, size := range []uint32{1, ^uint32(0), 1 << 30} {
		if _, err := e.fieldBytes(envField{flags: envModeFlate, length: uint32(buf.Len()), origLen: size}); err == nil {
			t.Fatal("wrong flate size")
		}
	}
}

func TestLargeFrames(t *testing.T) {
	// Exercise the streaming threshold without a half-gigabyte CI allocation.
	src := bytes.Repeat([]byte("abcd"), decodeWindow/4+1)
	old, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithSingleSegment(true))
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	for _, enc := range []*zstd.Encoder{old, zstdEnc} {
		frame := enc.EncodeAll(src, nil)
		got, err := decodeZstd(frame, -1)
		if err != nil || !bytes.Equal(src, got) {
			t.Fatalf("streaming roundtrip: %d %v", len(got), err)
		}
	}
	var h zstd.Header
	if err = h.Decode(zstdEnc.EncodeAll(src, nil)); err != nil || h.SingleSegment {
		t.Fatalf("new frame: %+v %v", h, err)
	}
	forged, _ := (&zstd.Header{SingleSegment: true, HasFCS: true, FrameContentSize: 1 << 30}).AppendTo(nil)
	if _, err := decodeZstd(forged, -1); err == nil {
		t.Fatal("accepted truncated frame")
	}
}

func TestTransitReferenceFallback(t *testing.T) {
	wants := []string{`["~#'","~:name"]`}
	env, plain := projectKeys(wants)
	for _, doc := range []string{`["^ ","~:name","^0"]`, `["^ ","~:a",["^ ","~:longname",1],"^0",2]`, `["^ ","~:name",["^ ","^12","^A"]]`} {
		got, err := appendProjectedJSON(nil, []byte(doc), wants, env, plain, true)
		if err != nil || !strings.HasPrefix(string(got), `["doc",`) {
			t.Fatalf("%s %v", got, err)
		}
	}
}
