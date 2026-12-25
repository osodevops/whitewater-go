package whitewater

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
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

const testCAPEM = `-----BEGIN CERTIFICATE-----
MIIBkDCCATWgAwIBAgIUJZKgQ+Eh6WiVGBOR+Tr2gz0naRkwCgYIKoZIzj0EAwIw
HTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMB4XDTI2MTIyNTExMTc0MloX
DTM2MTIyMjExMTc0MlowHTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMFkw
EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6M7Fzw2aLYTaauFFT046I0tCq0vIAdJn
B+DzBdiTkm8WxG99tQLaCibXcJxV1DFxXBb3PiSnyGSUrxzSYs5mG6NTMFEwHQYD
VR0OBBYEFG43C/P0PmG0asuM31tsnHIPgpOoMB8GA1UdIwQYMBaAFG43C/P0PmG0
asuM31tsnHIPgpOoMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIh
AKB7V56pB12N1RvFK1UaOKL5M3aSZ5RfwoVqrko64DT/AiEAivRlGH6SIAhzWqSt
OMmYbGyu8DY6Mpv57HW/NuaNx88=
-----END CERTIFICATE-----`

func TestBinaryAppendDefaultAndRouteEpochRefresh(t *testing.T) {
	var routeEpoch uint64 = 1
	binaryCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","storage_node_id":"node-1"}`))
		case "/v1/writers/routes":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"route_epoch":` + string(rune('0'+routeEpoch)) + `,"range_routes":[{"owner":"node-1","end_exclusive":null}]}`))
		case "/v1/writers/append-batch":
			if r.Header.Get("Content-Type") == FramesMediaType {
				binaryCount++
				var buf []byte
				buf = append(buf, "FSB1"...)
				buf = binary.BigEndian.AppendUint32(buf, 1)
				buf = binary.BigEndian.AppendUint32(buf, 64)
				buf = binary.BigEndian.AppendUint32(buf, 65536)
				buf = binary.BigEndian.AppendUint64(buf, 0)
				buf = binary.BigEndian.AppendUint64(buf, 0)
				buf = binary.BigEndian.AppendUint64(buf, 65536)
				buf = append(buf, 0)
				buf = append(buf, make([]byte, 16)...)
				buf = append(buf, 0, 0)
				buf = binary.BigEndian.AppendUint16(buf, 2)
				buf = append(buf, "c1"...)
				w.Header().Set("Content-Type", FramesMediaType)
				w.Header().Set("X-Whitewater-Route-Epoch", string(rune('0'+routeEpoch)))
				_, _ = w.Write(buf)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"results":[{"message_id":"00000000-0000-4000-8000-000000000001","cursor":"c2","deduplicated":false}],"feedback":{}}`))
		}
	}))
	defer srv.Close()
	c := NewClient("k", []string{srv.URL}, 5*time.Second)
	w := c.writer("orders.ingest", 1)
	if ep, err := w.RefreshRoutes(context.Background()); err != nil || ep != 1 {
		t.Fatalf("RefreshRoutes ep=%d err=%v", ep, err)
	}
	routeEpoch = 2
	res, err := w.AppendBatch(context.Background(), []AppendInput{{Key: []byte("k1"), Payload: []byte("v1")}})
	if err != nil || len(res.Results) != 1 {
		t.Fatalf("AppendBatch res=%+v err=%v", res, err)
	}
	if binaryCount != 1 || w.RouteEpoch() != 2 {
		t.Fatalf("binaryCount=%d routeEpoch=%d", binaryCount, w.RouteEpoch())
	}
	if _, err := w.UseJSON(true).AppendBatch(context.Background(), []AppendInput{{Key: []byte("k2"), Payload: []byte("v2")}}); err != nil {
		t.Fatal(err)
	}
	if binaryCount != 1 {
		t.Fatalf("UseJSON should not send binary frames, binaryCount=%d", binaryCount)
	}
}

func TestCustomTLSCAPEM(t *testing.T) {
	if _, err := NewClientWithTLSCAPEM("k", []string{"https://localhost:7371"}, time.Second, []byte(testCAPEM)); err != nil {
		t.Fatalf("valid CA PEM rejected: %v", err)
	}
	if _, err := NewClientWithTLSCAPEM("k", []string{"https://localhost:7371"}, time.Second, nil); err == nil {
		t.Fatal("empty CA PEM must fail")
	}
	if _, err := NewClientWithTLSCAPEM("k", []string{"https://localhost:7371"}, time.Second, []byte("not-a-pem")); err == nil {
		t.Fatal("invalid CA PEM must fail")
	}
	if _, err := NewClientWithTLSCACertPath("k", []string{"https://localhost:7371"}, time.Second, "/nonexistent/ca.pem"); err == nil {
		t.Fatal("missing CA path must fail")
	}
}
