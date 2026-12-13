package main

import (
	"bytes"
	"compress/flate"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"
	bolt "go.etcd.io/bbolt"
)

// A stored value is one of:
//   - plain transit JSON (small uncompressed document, or fallback)
//   - "PBZ1" compressed plain value: "PBZ1" [uvarint origLen] [zstd bytes]
//   - "PBB2" envelope (current): compact varint header, shared zstd small-field
//     block, independent compressed large fields, and raw binary byte[] storage
//   - "PBB1" / "DRS1" envelope (legacy read compatibility)
//
// PBB2 layout:
//
//	envelope  := "PBB2" [uvarint headerLen] [header] [smallComp] [body...]
//	header    := [uvarint count] [uvarint smallCompLen] ([u8 smallCodec] if smallCompLen > 0)
//	             count * { [uvarint keyLen] [key] [u8 flags] [uvarint len] ([uvarint origLen] if flate) }
//
// Field offsets are NOT stored: each small field sits sequentially inside the
// decompressed small block, and each large field sits sequentially inside body.
// Reading a single large field never decompresses smallComp; reading several
// small fields decompresses smallComp once and never touches any large field.
var (
	envMagicV2     = []byte("PBB2")
	envMagicV1     = []byte("PBB1")
	legacyV1Magics = [][]byte{[]byte("PBB1"), []byte("DRS1")}
	plainZstdMagic = []byte("PBZ1")
)

const (
	// Low 2 bits of flags identify the field's storage mode. Modes 0/1/2 match
	// PBB1's raw/zstd/flate flags so V1 headers map directly into envField.
	envModeMask  byte = 0x03
	envModeRaw   byte = 0
	envModeZstd  byte = 1
	envModeFlate byte = 2
	envModeSmall byte = 3 // packed into the envelope's shared small-field block

	// Bits 2-3 mark a Transit binary field stored as raw bytes instead of
	// Base64 JSON (eliminates the +33% Base64 blowup on attachments):
	//   envFlagBinary                  -> bare "\"~b<base64>\""
	//   envFlagBinary|envFlagBinaryTop -> top-level "{\"~#'\":\"~b<base64>\"}"
	envFlagBinary    byte = 0x04
	envFlagBinaryTop byte = 0x08

	// Legacy aliases kept for clarity in V1 parsing.
	envFlagZstd  byte = envModeZstd
	envFlagFlate byte = envModeFlate

	// Codec byte for PBB2's shared small-field block.
	smallCodecRaw  byte = 0
	smallCodecZstd byte = 1

	// compressMin is the smallest field stored/compressed independently;
	// fields smaller than this are packed together in PBB2's small-field block.
	compressMin  = 256
	maxValueSize = bolt.MaxValueSize
	maxSmallSize = 65535 * (compressMin - 1)
	decodeWindow = 16 << 20
	// plainCompressMin is the smallest plain document or small-field block
	// worth trying zstd on.
	plainCompressMin = 128
	// binaryUnwrapMin is the smallest Transit "\"~b...\"" blob worth decoding
	// from Base64 to raw bytes.
	binaryUnwrapMin = 64
)

// zstd beats flate on every axis for the transit JSON we store. SpeedBetter
// over SpeedDefault: ~19% smaller and ~38% faster to decompress (there is less
// to read), at ~1.7x slower compression - the right trade for documents that
// are written once and read many times. The encoders are safe for concurrent
// use, so one pair serves every request.
var (
	zstdEnc, _ = zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedBetterCompression),
		zstd.WithEncoderConcurrency(2),
		zstd.WithEncoderCRC(false),
	)
	zstdDec, _   = zstd.NewReader(nil, zstd.WithDecoderMaxMemory(decodeWindow), zstd.WithDecoderConcurrency(2))
	largeDecodes = make(chan struct{}, 2)
	strictB64    = base64.StdEncoding.Strict()
)

type envField struct {
	key     string
	off     uint32 // offset in body (modes 0/1/2) or decompressed small block (mode 3)
	length  uint32 // stored byte length in body (modes 0/1/2) or uncompressed length in small block (mode 3)
	origLen uint32 // required for flate (mode 2) and V1 verification; 0 for V2 zstd
	flags   byte
}

type rawEnvField struct {
	key  string
	blob []byte
}

type parsedEnv struct {
	fields     []envField
	body       []byte
	smallComp  []byte
	smallCodec byte
	smallRaw   []byte // lazily decompressed small block
}

// --- Plain value compression ("PBZ1") ---------------------------------------

// packPlain compresses plain values >= plainCompressMin with zstd when doing so
// strictly shrinks the stored bytes. Already-encoded envelopes are left alone.
func packPlain(v []byte) []byte {
	if len(v) < plainCompressMin || hasEnvMagic(v) {
		return v
	}
	z := zstdEnc.EncodeAll(v, nil)
	var hdr [4 + binary.MaxVarintLen64]byte
	copy(hdr[:4], plainZstdMagic)
	n := 4 + binary.PutUvarint(hdr[4:], uint64(len(v)))
	if n+len(z) >= len(v) {
		return v
	}
	out := make([]byte, n+len(z))
	copy(out[:n], hdr[:n])
	copy(out[n:], z)
	return out
}

// unpackPlain reverses packPlain. A value that merely starts with "PBZ1" (e.g.
// a literal string written via `put`) falls back to being returned unchanged.
func unpackPlain(v []byte) []byte {
	if len(v) < 6 || !bytes.Equal(v[:4], plainZstdMagic) {
		return v
	}
	origLen, n := binary.Uvarint(v[4:])
	if n <= 0 || origLen > maxValueSize {
		return v
	}
	out, err := decodeZstd(v[4+n:], int(origLen))
	if err != nil || uint64(len(out)) != origLen {
		return v
	}
	return out
}

// --- Transit binary unwrapping ("\"~b<base64>\"") ---------------------------

// unwrapTransitBinary detects a Transit :json / :json-verbose binary value:
//   - bare string:         "\"~b<base64>\""              -> envFlagBinary
//   - top-level verbose:   "{\"~#'\":\"~b<base64>\"}"    -> envFlagBinary|envFlagBinaryTop
//
// and decodes it to raw bytes so attachments don't pay Base64's +33% tax on
// disk. Strict RFC 4648 decoding with no line breaks guarantees byte-for-byte
// lossless re-encoding via wrapTransitBinary.
//
// Literal strings starting with "~b" are escaped by Transit as "\"~~b...\"", so
// they never match here.
func unwrapTransitBinary(blob []byte) ([]byte, byte, bool) {
	if len(blob) < binaryUnwrapMin {
		return nil, 0, false
	}
	var b64 []byte
	var flag byte
	switch {
	case blob[0] == '"' && blob[len(blob)-1] == '"' && blob[1] == '~' && blob[2] == 'b':
		b64 = blob[3 : len(blob)-1]
		flag = envFlagBinary
	case bytes.HasPrefix(blob, []byte(`{"~#'":"~b`)) && bytes.HasSuffix(blob, []byte(`"}`)):
		b64 = blob[len(`{"~#'":"~b`) : len(blob)-2]
		flag = envFlagBinary | envFlagBinaryTop
	default:
		return nil, 0, false
	}
	if len(b64) == 0 || len(b64)%4 != 0 || bytes.IndexAny(b64, "\r\n") >= 0 {
		return nil, 0, false
	}
	dst := make([]byte, base64.StdEncoding.DecodedLen(len(b64)))
	n, err := strictB64.Decode(dst, b64)
	if err != nil {
		return nil, 0, false
	}
	return dst[:n], flag, true
}

func wrapTransitBinary(raw []byte, flags byte) []byte {
	encLen := base64.StdEncoding.EncodedLen(len(raw))
	if flags&envFlagBinaryTop != 0 {
		const pre = `{"~#'":"~b`
		const suf = `"}`
		out := make([]byte, len(pre)+encLen+len(suf))
		copy(out, pre)
		base64.StdEncoding.Encode(out[len(pre):len(pre)+encLen], raw)
		copy(out[len(pre)+encLen:], suf)
		return out
	}
	out := make([]byte, 4+encLen)
	out[0], out[1], out[2] = '"', '~', 'b'
	base64.StdEncoding.Encode(out[3:3+encLen], raw)
	out[3+encLen] = '"'
	return out
}

// --- Envelope detection & parsing (V2 + legacy V1/DRS1) ---------------------

func isV2Magic(v []byte) bool {
	return len(v) >= 6 && bytes.Equal(v[:4], envMagicV2)
}

func isV1Magic(v []byte) bool {
	if len(v) < 8 {
		return false
	}
	for _, m := range legacyV1Magics {
		if bytes.Equal(v[:4], m) {
			return true
		}
	}
	return false
}

func hasEnvMagic(v []byte) bool {
	return isV2Magic(v) || isV1Magic(v)
}

// envelopeOf parses v as an envelope (V2 or legacy V1/DRS1), reporting ok=false
// when it is not one. A plain value that merely starts with the magic falls
// back to being treated as plain rather than failing the read.
func envelopeOf(v []byte) (*parsedEnv, bool) {
	if !hasEnvMagic(v) {
		return nil, false
	}
	env, err := parseEnvelope(v)
	if err != nil {
		return nil, false
	}
	return env, true
}

func parseEnvelope(v []byte) (*parsedEnv, error) {
	if isV2Magic(v) {
		return parseEnvelopeV2(v)
	}
	if isV1Magic(v) {
		return parseEnvelopeV1(v)
	}
	return nil, fmt.Errorf("not an envelope")
}

func parseEnvelopeV1(v []byte) (*parsedEnv, error) {
	hl := int(binary.BigEndian.Uint32(v[4:8]))
	if hl < 2 || hl > len(v)-8 {
		return nil, fmt.Errorf("bad envelope header length: %d", hl)
	}
	hdr, body := v[8:8+hl], v[8+hl:]
	n := int(binary.BigEndian.Uint16(hdr[0:2]))
	if n > (hl-2)/15 {
		return nil, fmt.Errorf("truncated envelope fields")
	}
	fields := make([]envField, 0, n)
	p := 2
	for i := 0; i < n; i++ {
		if p+2 > len(hdr) {
			return nil, fmt.Errorf("truncated envelope header")
		}
		kl := int(binary.BigEndian.Uint16(hdr[p : p+2]))
		p += 2
		if p+kl+13 > len(hdr) {
			return nil, fmt.Errorf("truncated envelope header")
		}
		f := envField{
			key:     string(hdr[p : p+kl]),
			off:     binary.BigEndian.Uint32(hdr[p+kl : p+kl+4]),
			length:  binary.BigEndian.Uint32(hdr[p+kl+4 : p+kl+8]),
			origLen: binary.BigEndian.Uint32(hdr[p+kl+8 : p+kl+12]),
			flags:   hdr[p+kl+12],
		}
		p += kl + 13
		if f.flags > envModeFlate || f.origLen > maxValueSize || uint64(f.off)+uint64(f.length) > uint64(len(body)) {
			return nil, fmt.Errorf("envelope field %q out of range", f.key)
		}
		fields = append(fields, f)
	}
	return &parsedEnv{fields: fields, body: body}, nil
}

func parseEnvelopeV2(v []byte) (*parsedEnv, error) {
	hdrLen, n := binary.Uvarint(v[4:])
	if n <= 0 || hdrLen == 0 || hdrLen > uint64(len(v)-4-n) {
		return nil, fmt.Errorf("bad v2 envelope header length")
	}
	hdrStart := 4 + n
	hdrEnd := hdrStart + int(hdrLen)
	hdr, rest := v[hdrStart:hdrEnd], v[hdrEnd:]

	p := 0
	count, c := binary.Uvarint(hdr[p:])
	if c <= 0 || count > 0xFFFF {
		return nil, fmt.Errorf("bad v2 envelope field count")
	}
	p += c

	smallCompLen, c := binary.Uvarint(hdr[p:])
	if c <= 0 || smallCompLen > uint64(len(rest)) {
		return nil, fmt.Errorf("bad v2 envelope small block length")
	}
	p += c

	var smallCodec byte
	var smallComp []byte
	if smallCompLen > 0 {
		if p >= len(hdr) {
			return nil, fmt.Errorf("truncated v2 envelope small codec")
		}
		smallCodec = hdr[p]
		p++
		if smallCodec != smallCodecRaw && smallCodec != smallCodecZstd {
			return nil, fmt.Errorf("unknown v2 small codec: %d", smallCodec)
		}
		smallComp = rest[:smallCompLen]
	}
	body := rest[smallCompLen:]

	if count > uint64((len(hdr)-p)/3) {
		return nil, fmt.Errorf("truncated v2 fields")
	}
	fields := make([]envField, 0, count)
	var smallOff, bodyOff uint32
	for i := 0; i < int(count); i++ {
		kl, c := binary.Uvarint(hdr[p:])
		if c <= 0 || kl > 0xFFFF || p+c+int(kl)+1 > len(hdr) {
			return nil, fmt.Errorf("truncated v2 envelope key")
		}
		p += c
		key := string(hdr[p : p+int(kl)])
		p += int(kl)

		flags := hdr[p]
		p++
		if flags&^(envModeMask|envFlagBinary|envFlagBinaryTop) != 0 {
			return nil, fmt.Errorf("unknown v2 field flags: %d", flags)
		}
		mode := flags & envModeMask

		fl, c := binary.Uvarint(hdr[p:])
		if c <= 0 || fl > maxValueSize {
			return nil, fmt.Errorf("invalid v2 field length")
		}
		p += c

		var origLen uint32
		if mode == envModeFlate {
			ol, c := binary.Uvarint(hdr[p:])
			if c <= 0 || ol > maxValueSize {
				return nil, fmt.Errorf("invalid v2 flate origLen")
			}
			p += c
			origLen = uint32(ol)
		}

		if mode == envModeSmall {
			if fl >= compressMin || (smallCompLen == 0 && fl != 0) {
				return nil, fmt.Errorf("invalid v2 small field")
			}
			fields = append(fields, envField{
				key:     key,
				off:     smallOff,
				length:  uint32(fl),
				origLen: uint32(fl),
				flags:   flags,
			})
			smallOff += uint32(fl)
		} else {
			if uint64(bodyOff)+fl > uint64(len(body)) {
				return nil, fmt.Errorf("v2 envelope field %q out of range", key)
			}
			fields = append(fields, envField{
				key:     key,
				off:     bodyOff,
				length:  uint32(fl),
				origLen: origLen,
				flags:   flags,
			})
			bodyOff += uint32(fl)
		}
	}
	if p != len(hdr) || int(bodyOff) != len(body) || (smallCodec == smallCodecRaw && len(smallComp) != int(smallOff)) {
		return nil, fmt.Errorf("v2 envelope size mismatch")
	}
	return &parsedEnv{
		fields:     fields,
		body:       body,
		smallComp:  smallComp,
		smallCodec: smallCodec,
	}, nil
}

// --- Envelope building & mutation (V2) --------------------------------------

func compressSmallBlock(raw []byte) ([]byte, byte) {
	if len(raw) == 0 {
		return nil, smallCodecRaw
	}
	if len(raw) >= plainCompressMin {
		if z := zstdEnc.EncodeAll(raw, nil); len(z) < len(raw) {
			return z, smallCodecZstd
		}
	}
	return raw, smallCodecRaw
}

func marshalEnvelopeV2(fields []envField, smallComp []byte, smallCodec byte, body []byte) ([]byte, error) {
	if len(fields) > 0xFFFF {
		return nil, fmt.Errorf("too many fields: %d (max %d)", len(fields), 0xFFFF)
	}
	// Estimate header size generously to avoid reallocations.
	hdr := make([]byte, 0, 16+len(fields)*16)
	hdr = binary.AppendUvarint(hdr, uint64(len(fields)))
	hdr = binary.AppendUvarint(hdr, uint64(len(smallComp)))
	if len(smallComp) > 0 {
		hdr = append(hdr, smallCodec)
	}
	for _, f := range fields {
		if len(f.key) > 0xFFFF {
			return nil, fmt.Errorf("field key too long: %d bytes (max %d)", len(f.key), 0xFFFF)
		}
		hdr = binary.AppendUvarint(hdr, uint64(len(f.key)))
		hdr = append(hdr, f.key...)
		// Normalize legacy empty small fields too. Removing the last nonempty
		// sibling must not leave a small field without a block for old readers.
		if f.length == 0 && f.flags&envModeMask == envModeSmall {
			f.flags &^= envModeMask
		}
		hdr = append(hdr, f.flags)
		hdr = binary.AppendUvarint(hdr, uint64(f.length))
		if f.flags&envModeMask == envModeFlate {
			hdr = binary.AppendUvarint(hdr, uint64(f.origLen))
		}
	}

	var pre [4 + binary.MaxVarintLen64]byte
	copy(pre[:4], envMagicV2)
	pn := 4 + binary.PutUvarint(pre[4:], uint64(len(hdr)))

	size := pn + len(hdr) + len(smallComp) + len(body)
	if size > maxValueSize {
		return nil, fmt.Errorf("encoded envelope exceeds bbolt value limit")
	}
	out := make([]byte, size)
	pos := copy(out, pre[:pn])
	pos += copy(out[pos:], hdr)
	pos += copy(out[pos:], smallComp)
	copy(out[pos:], body)
	return out, nil
}

// prepareField prepares one raw transit JSON field blob for storage in PBB2:
// unwraps Transit binary Base64 if applicable, then decides whether it belongs
// in the shared small block or as an independently compressed large blob.
func prepareField(blob []byte) (stored []byte, origLen uint32, flags byte, isSmall bool) {
	payload := blob
	var binFlag byte
	if rawBin, bf, ok := unwrapTransitBinary(blob); ok {
		payload = rawBin
		binFlag = bf
	}
	if len(payload) == 0 {
		return payload, 0, envModeRaw, false
	}
	if len(payload) < compressMin {
		return payload, uint32(len(payload)), envModeSmall | binFlag, true
	}
	c, mode, ok := compressField(payload)
	if ok {
		return c, uint32(len(payload)), mode | binFlag, false
	}
	return payload, uint32(len(payload)), envModeRaw | binFlag, false
}

// encodeEnvelopeV2 builds a PBB2 envelope from key/blob pairs.
func encodeEnvelopeV2(items []rawEnvField) ([]byte, error) {
	if len(items) > 0xFFFF {
		return nil, fmt.Errorf("too many fields: %d (max %d)", len(items), 0xFFFF)
	}
	fields := make([]envField, 0, len(items))
	var smallBuf bytes.Buffer
	var bodyBuf bytes.Buffer
	for _, it := range items {
		stored, origLen, flags, isSmall := prepareField(it.blob)
		if isSmall {
			fields = append(fields, envField{
				key:     it.key,
				off:     uint32(smallBuf.Len()),
				length:  uint32(len(stored)),
				origLen: origLen,
				flags:   flags,
			})
			smallBuf.Write(stored)
		} else {
			fields = append(fields, envField{
				key:     it.key,
				off:     uint32(bodyBuf.Len()),
				length:  uint32(len(stored)),
				origLen: origLen,
				flags:   flags,
			})
			bodyBuf.Write(stored)
		}
	}
	smallComp, smallCodec := compressSmallBlock(smallBuf.Bytes())
	return marshalEnvelopeV2(fields, smallComp, smallCodec, bodyBuf.Bytes())
}

// buildEnvelopeV1 writes the legacy PBB1 layout (kept for backward-compatibility
// tests verifying that V1 envelopes stored on disk remain readable and mutable).
func buildEnvelopeV1(fields []envField, body []byte) ([]byte, error) {
	if len(fields) > 0xFFFF {
		return nil, fmt.Errorf("too many fields: %d (max %d)", len(fields), 0xFFFF)
	}
	hl := 2
	for _, f := range fields {
		if len(f.key) > 0xFFFF {
			return nil, fmt.Errorf("field key too long: %d bytes (max %d)", len(f.key), 0xFFFF)
		}
		hl += 2 + len(f.key) + 13
	}
	out := make([]byte, 8+hl+len(body))
	copy(out, envMagicV1)
	binary.BigEndian.PutUint32(out[4:8], uint32(hl))
	binary.BigEndian.PutUint16(out[8:10], uint16(len(fields)))
	p := 10
	for _, f := range fields {
		binary.BigEndian.PutUint16(out[p:p+2], uint16(len(f.key)))
		p += 2
		copy(out[p:], f.key)
		p += len(f.key)
		binary.BigEndian.PutUint32(out[p:p+4], f.off)
		binary.BigEndian.PutUint32(out[p+4:p+8], f.length)
		binary.BigEndian.PutUint32(out[p+8:p+12], f.origLen)
		out[p+12] = f.flags
		p += 13
	}
	copy(out[8+hl:], body)
	return out, nil
}

// ensureSmallRaw lazily decompresses the shared small-field block once.
func (e *parsedEnv) ensureSmallRaw() ([]byte, error) {
	if e.smallRaw != nil || len(e.smallComp) == 0 {
		return e.smallRaw, nil
	}
	if e.smallCodec == smallCodecZstd {
		size := 0
		for _, f := range e.fields {
			if f.flags&envModeMask == envModeSmall {
				size += int(f.length)
			}
		}
		if size > maxSmallSize {
			return nil, fmt.Errorf("small block too large")
		}
		out, err := decodeZstd(e.smallComp, size)
		if err != nil {
			return nil, err
		}
		e.smallRaw = out
	} else {
		e.smallRaw = e.smallComp
	}
	return e.smallRaw, nil
}

// updateField replaces or appends `want` inside `e` and returns a newly encoded
// PBB2 envelope. Untouched large field blobs are copied verbatim without
// decompressing; untouched small blocks are copied verbatim when a large field
// is replaced by another large field.
func (e *parsedEnv) updateField(want string, blob []byte, allowAdd bool) (envBytes []byte, found bool, full bool, err error) {
	idx := -1
	for i := range e.fields {
		if e.fields[i].key == want {
			idx = i
			break
		}
	}
	if idx < 0 {
		if !allowAdd {
			return nil, false, false, fmt.Errorf("no such field: %s", want)
		}
		if len(e.fields) >= 0xFFFF || len(want) > 0xFFFF {
			return nil, false, true, nil
		}
	}

	stored, origLen, flags, newIsSmall := prepareField(blob)
	oldWasSmall := idx >= 0 && (e.fields[idx].flags&envModeMask) == envModeSmall
	touchSmall := oldWasSmall || newIsSmall

	var smallRaw []byte
	if touchSmall {
		if smallRaw, err = e.ensureSmallRaw(); err != nil {
			return nil, false, false, err
		}
	}

	newFields := make([]envField, 0, len(e.fields)+1)
	var smallBuf bytes.Buffer
	var bodyBuf bytes.Buffer

	for i, f := range e.fields {
		if i == idx {
			if newIsSmall {
				newFields = append(newFields, envField{
					key: want, off: uint32(smallBuf.Len()), length: uint32(len(stored)),
					origLen: origLen, flags: flags,
				})
				smallBuf.Write(stored)
			} else {
				newFields = append(newFields, envField{
					key: want, off: uint32(bodyBuf.Len()), length: uint32(len(stored)),
					origLen: origLen, flags: flags,
				})
				bodyBuf.Write(stored)
			}
			continue
		}
		if f.flags&envModeMask == envModeSmall {
			if touchSmall {
				src, err := fieldSlice(smallRaw, f)
				if err != nil {
					return nil, false, false, err
				}
				f.off = uint32(smallBuf.Len())
				smallBuf.Write(src)
			}
			newFields = append(newFields, f)
		} else {
			src, err := fieldSlice(e.body, f)
			if err != nil {
				return nil, false, false, err
			}
			f.off = uint32(bodyBuf.Len())
			bodyBuf.Write(src)
			newFields = append(newFields, f)
		}
	}

	if idx < 0 {
		if newIsSmall {
			newFields = append(newFields, envField{
				key: want, off: uint32(smallBuf.Len()), length: uint32(len(stored)),
				origLen: origLen, flags: flags,
			})
			smallBuf.Write(stored)
		} else {
			newFields = append(newFields, envField{
				key: want, off: uint32(bodyBuf.Len()), length: uint32(len(stored)),
				origLen: origLen, flags: flags,
			})
			bodyBuf.Write(stored)
		}
	}

	smallComp, smallCodec := e.smallComp, e.smallCodec
	if touchSmall {
		smallComp, smallCodec = compressSmallBlock(smallBuf.Bytes())
	}
	out, err := marshalEnvelopeV2(newFields, smallComp, smallCodec, bodyBuf.Bytes())
	return out, idx >= 0, false, err
}

// removeField removes `want` from `e` and returns the rebuilt PBB2 envelope.
// Untouched large fields (and untouched small blocks when removing a large
// field) are copied verbatim.
func (e *parsedEnv) removeField(want string) (envBytes []byte, found bool, err error) {
	idx := -1
	for i := range e.fields {
		if e.fields[i].key == want {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, false, nil
	}

	touchSmall := (e.fields[idx].flags & envModeMask) == envModeSmall
	var smallRaw []byte
	if touchSmall {
		if smallRaw, err = e.ensureSmallRaw(); err != nil {
			return nil, false, err
		}
	}

	kept := make([]envField, 0, len(e.fields)-1)
	var smallBuf bytes.Buffer
	var bodyBuf bytes.Buffer
	for i, f := range e.fields {
		if i == idx {
			continue
		}
		if f.flags&envModeMask == envModeSmall {
			if touchSmall {
				src, err := fieldSlice(smallRaw, f)
				if err != nil {
					return nil, false, err
				}
				f.off = uint32(smallBuf.Len())
				smallBuf.Write(src)
			}
			kept = append(kept, f)
		} else {
			src, err := fieldSlice(e.body, f)
			if err != nil {
				return nil, false, err
			}
			f.off = uint32(bodyBuf.Len())
			bodyBuf.Write(src)
			kept = append(kept, f)
		}
	}

	smallComp, smallCodec := e.smallComp, e.smallCodec
	if touchSmall {
		smallComp, smallCodec = compressSmallBlock(smallBuf.Bytes())
	}
	out, err := marshalEnvelopeV2(kept, smallComp, smallCodec, bodyBuf.Bytes())
	return out, true, err
}

// --- Field compression & decompression --------------------------------------

// compressField returns the compressed bytes, the codec flag, and whether
// compressing helped.
//
// zstd first: it is smaller and much faster to decompress on the transit JSON
// we store. But zstd stores incompressible input raw, while flate still finds
// structure in a low-entropy alphabet (base64, hex), so flate is tried before
// giving up.
func compressField(b []byte) ([]byte, byte, bool) {
	if len(b) < compressMin {
		return b, 0, false
	}
	if out := zstdEnc.EncodeAll(b, nil); len(out) < len(b) {
		return out, envModeZstd, true
	}
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.BestSpeed)
	if err != nil {
		return b, 0, false
	}
	if _, err := w.Write(b); err != nil {
		return b, 0, false
	}
	if err := w.Close(); err != nil {
		return b, 0, false
	}
	if buf.Len() < len(b) {
		return buf.Bytes(), envModeFlate, true
	}
	return b, 0, false
}

// expected is -1 for PBB2's independently compressed fields. Do not
// preallocate an unverified original size. DecodeAll has a small hard cap,
// while large values grow incrementally as actual bytes are decoded.
func decodeZstd(blob []byte, expected int) ([]byte, error) {
	var h zstd.Header
	if err := h.Decode(blob); err != nil {
		return nil, err
	}
	if h.Skippable || expected > maxValueSize || h.FrameContentSize > maxValueSize || (expected >= 0 && h.HasFCS && h.FrameContentSize != uint64(expected)) {
		return nil, fmt.Errorf("invalid zstd size")
	}
	if h.HasFCS && h.FrameContentSize <= decodeWindow || !h.HasFCS && expected >= 0 && expected <= decodeWindow {
		raw, err := zstdDec.DecodeAll(blob, nil)
		if err == nil && expected >= 0 && len(raw) != expected {
			return nil, fmt.Errorf("zstd size mismatch")
		}
		return raw, err
	}
	largeDecodes <- struct{}{}
	defer func() { <-largeDecodes }()
	var input io.Reader = bytes.NewReader(blob)
	if h.SingleSegment {
		// v0.1.4 forced single-segment even for large values. Its encoder
		// used an 8 MiB search window. Supply an explicit window to the
		// streaming decoder so a forged content size cannot size its history.
		h.SingleSegment = false
		h.WindowSize = decodeWindow
		header, err := h.AppendTo(nil)
		if err != nil {
			return nil, err
		}
		input = io.MultiReader(bytes.NewReader(header), bytes.NewReader(blob[h.HeaderSize:]))
	}
	dec, err := zstd.NewReader(input, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(decodeWindow), zstd.WithDecodeBuffersBelow(0))
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	if h.HasFCS {
		expected = int(h.FrameContentSize)
	}
	return readBounded(dec, expected)
}

func readBounded(r io.Reader, expected int) ([]byte, error) {
	limit := expected
	if limit < 0 {
		limit = maxValueSize
	}
	if limit > maxValueSize {
		return nil, fmt.Errorf("value too large")
	}
	raw, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > limit || (expected >= 0 && len(raw) != expected) {
		return nil, fmt.Errorf("decompressed size mismatch")
	}
	return raw, nil
}

func fieldSlice(src []byte, f envField) ([]byte, error) {
	end := uint64(f.off) + uint64(f.length)
	if end > uint64(len(src)) {
		return nil, fmt.Errorf("field %q out of range", f.key)
	}
	return src[f.off:end], nil
}

func (e *parsedEnv) fieldBytes(f envField) ([]byte, error) {
	mode := f.flags & envModeMask
	src := e.body
	if mode == envModeSmall {
		var err error
		src, err = e.ensureSmallRaw()
		if err != nil {
			return nil, err
		}
	}
	raw, err := fieldSlice(src, f)
	if err != nil {
		return nil, err
	}
	switch mode {
	case envModeZstd:
		expected := -1
		if f.origLen > 0 {
			expected = int(f.origLen)
		}
		raw, err = decodeZstd(raw, expected)
	case envModeFlate:
		reader := flate.NewReader(bytes.NewReader(raw))
		defer reader.Close()
		raw, err = readBounded(reader, int(f.origLen))
	}
	if err != nil {
		return nil, err
	}
	if f.flags&envFlagBinary != 0 {
		return wrapTransitBinary(raw, f.flags), nil
	}
	return raw, nil
}

// valuePayload renders a stored value for the client. Envelopes come back as
// their per-field blobs rather than reassembled into one transit value: each
// blob was encoded by its own writer, so its `"^N"` cache references are only
// valid when that blob is decoded on its own.
//
//	["doc", "<transit json>"]        - a plain value
//	["fields", [[key blob] ...]]     - an envelope
func valuePayload(v []byte) (interface{}, error) {
	env, ok := envelopeOf(v)
	if !ok {
		return []interface{}{"doc", string(unpackPlain(v))}, nil
	}
	out := make([]interface{}, 0, len(env.fields))
	for _, f := range env.fields {
		blob, err := env.fieldBytes(f)
		if err != nil {
			return nil, err
		}
		out = append(out, []interface{}{f.key, string(blob)})
	}
	return []interface{}{"fields", out}, nil
}
