package whitewater

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"testing"
)

// Produced by lz4_flex 0.13.1 (the server's compressor).
const lz4PlainA = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627abababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababab6465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b"
const lz4BlockA = "ff1b000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627abab0200c7f0196465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b"

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fsr2Body(key, payload []byte) []byte {
	var b bytes.Buffer
	b.WriteString("FSR2")
	b.Write(make([]byte, 16+16+8+8+8))
	_ = binary.Write(&b, binary.BigEndian, uint32(len(key)))
	_ = binary.Write(&b, binary.BigEndian, uint32(len(payload)))
	_ = binary.Write(&b, binary.BigEndian, uint16(0))
	b.Write(key)
	b.Write(payload)
	return b.Bytes()
}

func storedFrame(body []byte) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	out = append(out, body...)
	return binary.BigEndian.AppendUint32(out, crc32.ChecksumIEEE(body))
}

func pageOf(next string, frames ...[]byte) []byte {
	out := binary.LittleEndian.AppendUint32(nil, uint32(len(frames)))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(next)))
	out = append(out, next...)
	for _, f := range frames {
		out = binary.LittleEndian.AppendUint32(out, 1)
		out = append(out, 'c')
		out = binary.LittleEndian.AppendUint32(out, uint32(len(f)))
		out = append(out, f...)
	}
	return out
}

func TestBinaryPageDecodesEveryFrameVersion(t *testing.T) {
	plain := mustHex(t, lz4PlainA)
	block := mustHex(t, lz4BlockA)
	out := make([]byte, len(plain))
	if n, err := lz4BlockDecompress(block, out); err != nil || n != len(plain) || !bytes.Equal(out, plain) {
		t.Fatalf("lz4 decode mismatch: n=%d err=%v", n, err)
	}
	fsr2 := fsr2Body([]byte("k"), plain)
	// A literal-only LZ4 block wrapping the FSR2 body is a valid FSR3 envelope.
	lit := []byte{0xF0}
	rest := len(fsr2) - 15
	for ; rest >= 255; rest -= 255 {
		lit = append(lit, 255)
	}
	lit = append(append(lit, byte(rest)), fsr2...)
	fsr3 := append([]byte("FSR3"), binary.BigEndian.AppendUint32(nil, uint32(len(fsr2)))...)
	fsr3 = append(fsr3, lit...)
	var fsr1 bytes.Buffer
	fsr1.WriteString("FSR1")
	fsr1.Write(make([]byte, 16+16+8+8))
	_ = binary.Write(&fsr1, binary.BigEndian, uint32(1))
	_ = binary.Write(&fsr1, binary.BigEndian, uint32(3))
	_ = binary.Write(&fsr1, binary.BigEndian, uint16(0))
	fsr1.WriteString("kabc")
	count, total, next, err := parseBinaryPage(pageOf("n1", storedFrame(fsr2), storedFrame(fsr3), storedFrame(fsr1.Bytes())))
	if err != nil || count != 3 || next != "n1" || total != int64(2*len(plain)+3) {
		t.Fatalf("count=%d total=%d next=%q err=%v", count, total, next, err)
	}
}

func TestBinaryPageFailsClosedInsteadOfPanicking(t *testing.T) {
	good := pageOf("", storedFrame(fsr2Body([]byte("k"), []byte("v"))))
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-6] ^= 1
	cases := map[string][]byte{
		"checksum":  flipped,
		"truncated": good[:len(good)-3],
		"trailing":  append(append([]byte(nil), good...), 0),
		"header":    {1, 0},
		"magic":     pageOf("", storedFrame(append([]byte("XXXX"), fsr2Body(nil, nil)[4:]...))),
	}
	for name, page := range cases {
		if _, _, _, err := parseBinaryPage(page); !errors.Is(err, errCorruptPage) {
			t.Errorf("%s: want errCorruptPage, got %v", name, err)
		}
	}
}

func TestAlreadyExistsIsDecidedByCode(t *testing.T) {
	if !IsAlreadyExists(&Error{Code: "resource.exists", Message: "x"}) {
		t.Error("code must decide")
	}
	if IsAlreadyExists(&Error{Code: "refused", Message: "resource already exists: Feed a.b"}) {
		t.Error("a different code must not be overridden by text")
	}
	if !IsAlreadyExists(&Error{Message: "resource already exists: Feed a.b"}) {
		t.Error("code-less legacy refusal uses the exact server prefix")
	}
	if IsAlreadyExists(&Error{Message: "acknowledgement exists but mismatched"}) {
		t.Error("loose text must not match")
	}
	if DefaultMaxPageSize != 1000 {
		t.Errorf("DefaultMaxPageSize = %d", DefaultMaxPageSize)
	}
}

func TestOwnersMapToEndpointsByReportedIdentity(t *testing.T) {
	serve := func(id string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","storage_node_id":"` + id + `"}`))
		}))
	}
	a, b := serve("control-7"), serve("control-9")
	defer a.Close()
	defer b.Close()
	tr := newTransport([]string{a.URL, b.URL}, "k", 0)
	if got := tr.endpointForNode("control-9"); got != b.URL {
		t.Fatalf("control-9 -> %q, want %q", got, b.URL)
	}
	if got := tr.endpointForNode("whitewater-node2"); got != "" {
		t.Fatalf("unreported owner must not be guessed, got %q", got)
	}
}
