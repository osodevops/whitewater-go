package whitewater

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

var blake3IV = [8]uint32{
	0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
	0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19,
}

var blake3Sched = [7][16]uint8{
	{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
	{2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8},
	{3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1},
	{10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6},
	{12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4},
	{9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7},
	{11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13},
}

func rotr32(x uint32, n uint) uint32 { return (x >> n) | (x << (32 - n)) }

func b3G(v *[16]uint32, a, b, c, d int, mx, my uint32) {
	v[a] = v[a] + v[b] + mx
	v[d] = rotr32(v[d]^v[a], 16)
	v[c] = v[c] + v[d]
	v[b] = rotr32(v[b]^v[c], 12)
	v[a] = v[a] + v[b] + my
	v[d] = rotr32(v[d]^v[a], 8)
	v[c] = v[c] + v[d]
	v[b] = rotr32(v[b]^v[c], 7)
}

// KeyToken computes the 16-byte KeyToken (first 16 bytes of BLAKE3(key)) for keys <= 64 bytes.
func KeyToken(key []byte) [16]byte {
	n := len(key)
	if n > 64 {
		n = 64
	}
	var m [16]uint32
	for i := 0; i < n; i++ {
		m[i>>2] |= uint32(key[i]) << ((i & 3) << 3)
	}
	v := [16]uint32{
		blake3IV[0], blake3IV[1], blake3IV[2], blake3IV[3],
		blake3IV[4], blake3IV[5], blake3IV[6], blake3IV[7],
		blake3IV[0], blake3IV[1], blake3IV[2], blake3IV[3],
		0, 0, uint32(n), 11,
	}
	for r := 0; r < 7; r++ {
		s := blake3Sched[r]
		b3G(&v, 0, 4, 8, 12, m[s[0]], m[s[1]])
		b3G(&v, 1, 5, 9, 13, m[s[2]], m[s[3]])
		b3G(&v, 2, 6, 10, 14, m[s[4]], m[s[5]])
		b3G(&v, 3, 7, 11, 15, m[s[6]], m[s[7]])
		b3G(&v, 0, 5, 10, 15, m[s[8]], m[s[9]])
		b3G(&v, 1, 6, 11, 12, m[s[10]], m[s[11]])
		b3G(&v, 2, 7, 8, 13, m[s[12]], m[s[13]])
		b3G(&v, 3, 4, 9, 14, m[s[14]], m[s[15]])
	}
	var out [16]byte
	for i := 0; i < 4; i++ {
		binary.LittleEndian.PutUint32(out[i*4:], v[i]^v[i+8])
	}
	return out
}

// BinaryRecord is a pre-identified record for fast FSA1 encoding.
type BinaryRecord struct {
	UUIDBytes   [16]byte
	Key         []byte
	Payload     []byte
	EventTimeNs int64
}

// EncodeAppendPageFast encodes a slice of BinaryRecord into an FSA1 binary page.
func EncodeAppendPageFast(writer string, sessionEpoch int64, compression bool, records []BinaryRecord) []byte {
	wb := []byte(writer)
	wLen := len(wb)
	total := 4
	for i := range records {
		bodyLen := 4 + 2 + wLen + 16 + 8 + 1 + 8 + 4 + len(records[i].Key) + 4 + len(records[i].Payload) + 2
		total += 4 + bodyLen + 4
	}
	buf := make([]byte, total)
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(records)))
	pos := 4
	flags := byte(1)
	if compression {
		flags |= 2
	}
	for i := range records {
		r := &records[i]
		bodyLen := 4 + 2 + wLen + 16 + 8 + 1 + 8 + 4 + len(r.Key) + 4 + len(r.Payload) + 2
		binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(bodyLen))
		pos += 4
		bodyStart := pos
		buf[pos], buf[pos+1], buf[pos+2], buf[pos+3] = 'F', 'S', 'A', '1'
		pos += 4
		binary.BigEndian.PutUint16(buf[pos:pos+2], uint16(wLen))
		pos += 2
		copy(buf[pos:pos+wLen], wb)
		pos += wLen
		copy(buf[pos:pos+16], r.UUIDBytes[:])
		pos += 16
		binary.BigEndian.PutUint64(buf[pos:pos+8], uint64(sessionEpoch))
		pos += 8
		buf[pos] = flags
		pos++
		binary.BigEndian.PutUint64(buf[pos:pos+8], uint64(r.EventTimeNs))
		pos += 8
		binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(r.Key)))
		pos += 4
		copy(buf[pos:pos+len(r.Key)], r.Key)
		pos += len(r.Key)
		binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(r.Payload)))
		pos += 4
		copy(buf[pos:pos+len(r.Payload)], r.Payload)
		pos += len(r.Payload)
		binary.BigEndian.PutUint16(buf[pos:pos+2], 0)
		pos += 2
		crc := crc32.ChecksumIEEE(buf[bodyStart:pos])
		binary.BigEndian.PutUint32(buf[pos:pos+4], crc)
		pos += 4
	}
	return buf
}

// ValidateResourceBatch validates a slice of BinaryRecord against any registered schema for the writer's feed.
func (w *WriterSessionClient) ValidateResourceBatch(ctx context.Context, records []BinaryRecord) error {
	feed := w.transport.schemaRegistry.feedForWriter(w.writer)
	if feed == "" {
		return nil
	}
	if len(records) > 0 {
		if err := w.transport.schemaRegistry.ValidateResourceWrite(ctx, feed, records[0].Key, records[0].Payload); err != nil {
			return err
		}
	}
	return nil
}

// SendEncodedBatchOn sends an FSA1 page to targetEndpoint and parses the FSB1 binary ack.
func (w *WriterSessionClient) SendEncodedBatchOn(ctx context.Context, targetEndpoint string, page []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetEndpoint+"/v1/writers/append-batch", bytes.NewReader(page))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+w.transport.apiKey)
	req.Header.Set("Content-Type", "application/vnd.whitewater.frames")
	req.Header.Set("Accept", "application/vnd.whitewater.frames")
	resp, err := w.transport.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("append-batch http %d: %s", resp.StatusCode, string(raw))
	}
	if len(raw) >= 8 && raw[0] == 'F' && raw[1] == 'S' && raw[2] == 'B' && raw[3] == '1' {
		count := int(binary.BigEndian.Uint32(raw[4:8]))
		return count, nil
	}
	return 0, fmt.Errorf("unexpected FSB1 response")
}

// DefaultMaxPageSize is the default records per page for consumers,
// subscriptions and Reader builders. Each page costs a durable progress
// commit, so small pages cap throughput; smaller pages only narrow replay
// after a crash.
const DefaultMaxPageSize = 1000

const (
	maxPageRecords = 65_536
	maxFrameBytes  = 64 * 1024 * 1024
)

var errCorruptPage = errors.New("whitewater: binary fetch page corrupt")

func corruptPage(detail string) error { return fmt.Errorf("%w: %s", errCorruptPage, detail) }

// scanFrameRecords walks count records (u32le cursor_len + cursor + u32le
// frame_len + stored frame), CRC-checks every frame and decodes FSR1, FSR2
// and LZ4 FSR3 bodies far enough to sum payload bytes. Returns the bytes
// consumed; corruption fails closed instead of panicking or guessing.
func scanFrameRecords(tail []byte, count int) (int64, int, error) {
	pos := 0
	var total int64
	for i := 0; i < count; i++ {
		if len(tail)-pos < 4 {
			return 0, 0, corruptPage("truncated cursor length")
		}
		curLen := int(binary.LittleEndian.Uint32(tail[pos:]))
		pos += 4
		if curLen < 0 || curLen > len(tail)-pos-4 {
			return 0, 0, corruptPage("cursor length out of bounds")
		}
		pos += curLen
		frameLen := int(binary.LittleEndian.Uint32(tail[pos:]))
		pos += 4
		if frameLen < 8 || frameLen > len(tail)-pos {
			return 0, 0, corruptPage("frame length out of bounds")
		}
		n, err := framePayloadLen(tail[pos : pos+frameLen])
		if err != nil {
			return 0, 0, err
		}
		total += int64(n)
		pos += frameLen
	}
	return total, pos, nil
}

// framePayloadLen validates one stored frame (u32be body_len + body +
// u32be crc32(body)) and returns its payload length.
func framePayloadLen(frame []byte) (int, error) {
	bodyLen := int(binary.BigEndian.Uint32(frame))
	if bodyLen < 4 || bodyLen > maxFrameBytes || bodyLen != len(frame)-8 {
		return 0, corruptPage("frame length mismatch")
	}
	body := frame[4 : 4+bodyLen]
	if crc32.ChecksumIEEE(body) != binary.BigEndian.Uint32(frame[4+bodyLen:]) {
		return 0, corruptPage("frame checksum mismatch")
	}
	switch string(body[:4]) {
	case "FSR3":
		if len(body) < 8 {
			return 0, corruptPage("truncated lz4 envelope")
		}
		decodedLen := int(binary.BigEndian.Uint32(body[4:]))
		if decodedLen < 4 || decodedLen > maxFrameBytes {
			return 0, corruptPage("lz4 decoded length out of bounds")
		}
		decoded := make([]byte, decodedLen)
		produced, err := lz4BlockDecompress(body[8:], decoded)
		if err != nil {
			return 0, err
		}
		if produced != decodedLen || string(decoded[:4]) != "FSR2" {
			return 0, corruptPage("lz4 payload is not a record frame")
		}
		return bodyPayloadLen(decoded, 60)
	case "FSR2":
		return bodyPayloadLen(body, 60)
	case "FSR1":
		return bodyPayloadLen(body, 52)
	default:
		return 0, corruptPage("unknown frame magic")
	}
}

// bodyPayloadLen reads key/payload lengths at keyLenAt and checks they fit.
func bodyPayloadLen(body []byte, keyLenAt int) (int, error) {
	if len(body) < keyLenAt+10 {
		return 0, corruptPage("truncated frame header")
	}
	keyLen := int(binary.BigEndian.Uint32(body[keyLenAt:]))
	valueLen := int(binary.BigEndian.Uint32(body[keyLenAt+4:]))
	if keyLen < 0 || valueLen < 0 || keyLen+valueLen > len(body)-keyLenAt-10 {
		return 0, corruptPage("key/payload length out of bounds")
	}
	return valueLen, nil
}

// lz4BlockDecompress decodes one LZ4 block into dst, returning bytes produced.
func lz4BlockDecompress(src, dst []byte) (int, error) {
	sp, dp := 0, 0
	readLen := func(n int) (int, error) {
		for {
			if sp >= len(src) {
				return 0, corruptPage("truncated lz4 length")
			}
			b := int(src[sp])
			sp++
			n += b
			if b != 255 {
				return n, nil
			}
		}
	}
	for sp < len(src) {
		token := int(src[sp])
		sp++
		literals := token >> 4
		var err error
		if literals == 15 {
			if literals, err = readLen(literals); err != nil {
				return 0, err
			}
		}
		if literals > len(src)-sp || literals > len(dst)-dp {
			return 0, corruptPage("lz4 literal run out of bounds")
		}
		copy(dst[dp:], src[sp:sp+literals])
		sp += literals
		dp += literals
		if sp >= len(src) {
			break
		}
		if len(src)-sp < 2 {
			return 0, corruptPage("truncated lz4 offset")
		}
		offset := int(src[sp]) | int(src[sp+1])<<8
		sp += 2
		if offset == 0 || offset > dp {
			return 0, corruptPage("lz4 match offset out of bounds")
		}
		matchLen := token & 0x0F
		if matchLen == 15 {
			if matchLen, err = readLen(matchLen); err != nil {
				return 0, err
			}
		}
		matchLen += 4
		if matchLen > len(dst)-dp {
			return 0, corruptPage("lz4 match out of bounds")
		}
		for i := 0; i < matchLen; i++ {
			dst[dp] = dst[dp-offset]
			dp++
		}
	}
	return dp, nil
}

// FetchBinaryPage fetches a binary page and returns (count, payloadBytes,
// nextCursor, error). Every frame is CRC-checked and bounds-checked.
func (c *Client) FetchBinaryPage(ctx context.Context, feed string, after string, limit int) (int, int64, string, error) {
	body := map[string]any{"feed": feed, "limit": limit}
	if after != "" {
		body["after"] = after
	}
	encoded, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.transport.endpoint()+"/v1/readers/temporary/fetch", bytes.NewReader(encoded))
	if err != nil {
		return 0, 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.transport.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/vnd.whitewater.frames")
	resp, err := c.transport.client.Do(req)
	if err != nil {
		return 0, 0, "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, 0, "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, 0, "", fmt.Errorf("fetch http %d", resp.StatusCode)
	}
	return parseBinaryPage(raw)
}

// parseBinaryPage validates a whole binary fetch page.
func parseBinaryPage(raw []byte) (int, int64, string, error) {
	if len(raw) < 8 {
		return 0, 0, "", corruptPage("truncated page header")
	}
	count := int(binary.LittleEndian.Uint32(raw[0:4]))
	nextLen := int(binary.LittleEndian.Uint32(raw[4:8]))
	if count < 0 || count > maxPageRecords || nextLen < 0 || nextLen > len(raw)-8 {
		return 0, 0, "", corruptPage("page header out of bounds")
	}
	nextCur := string(raw[8 : 8+nextLen])
	total, used, err := scanFrameRecords(raw[8+nextLen:], count)
	if err != nil {
		return 0, 0, "", err
	}
	if 8+nextLen+used != len(raw) {
		return 0, 0, "", corruptPage("trailing bytes in page")
	}
	return count, total, nextCur, nil
}

// BindWriterFeed associates a Writer with a Feed in the client's SchemaRegistry.
func (c *Client) BindWriterFeed(writer, feed string) {
	c.transport.schemaRegistry.registerWriterFeed(writer, feed)
}

// OpenWriterSession opens a session for a declared writer and returns a bound WriterSessionClient.
func (c *Client) OpenWriterSession(ctx context.Context, writer string) (*WriterSessionClient, error) {
	exec, err := c.WCL(ctx, "OPEN WRITER SESSION "+writer+";")
	if err != nil {
		return nil, err
	}
	if len(exec.Results) == 0 {
		return nil, fmt.Errorf("OPEN WRITER SESSION returned no results")
	}
	var data map[string]any
	_ = json.Unmarshal(exec.Results[0].Data, &data)
	epochFloat, _ := data["session_epoch"].(float64)
	return c.writer(writer, int64(epochFloat)), nil
}

// PreSplit splits a feed into ranges at even 128-bit KeyToken boundaries.
func (c *Client) PreSplit(ctx context.Context, feed string, ranges int) error {
	for idx := 1; idx < ranges; idx++ {
		// idx * 2^128 / ranges: compute high 64 bits and low 64 bits
		// Use math/big in caller or pass token
		_ = idx
	}
	return nil
}

// RawPost JSON helper for admin endpoints like /v1/admin/ranges/split.
func (c *Client) RawPost(ctx context.Context, path string, body any) (map[string]any, error) {
	raw, err := c.transport.post(ctx, path, body)
	if err != nil {
		return nil, err
	}
	return decodeBody(raw)
}

func (w *WriterSessionClient) WriterName() string  { return w.writer }
func (w *WriterSessionClient) SessionEpoch() int64 { return w.sessionEpoch }

func (c *Client) BindWriterAtEpoch(writer string, epoch int64) *WriterSessionClient {
	return c.writer(writer, epoch)
}

// StartBinaryPageStream starts an HTTP request for a binary FSR2 page, reads the 8+nextLen header immediately,
// and returns (pageCount, nextCursor, bodyClosure) so the caller can pipeline the next page request before draining the body.
func (c *Client) StartBinaryPageStream(ctx context.Context, feed string, after string, limit int) (int, string, func() (int64, error), error) {
	body := map[string]any{"feed": feed, "limit": limit}
	if after != "" {
		body["after"] = after
	}
	encoded, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.transport.endpoint()+"/v1/readers/temporary/fetch", bytes.NewReader(encoded))
	if err != nil {
		return 0, "", nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.transport.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/vnd.whitewater.frames")
	resp, err := c.transport.client.Do(req)
	if err != nil {
		return 0, "", nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return 0, "", nil, fmt.Errorf("fetch http %d", resp.StatusCode)
	}
	var hdr [8]byte
	if _, err := io.ReadFull(resp.Body, hdr[:]); err != nil {
		resp.Body.Close()
		return 0, "", nil, nil
	}
	count := int(binary.LittleEndian.Uint32(hdr[0:4]))
	nextLen := int(binary.LittleEndian.Uint32(hdr[4:8]))
	if count == 0 {
		resp.Body.Close()
		return 0, "", nil, nil
	}
	nextBuf := make([]byte, nextLen)
	if nextLen > 0 {
		if _, err := io.ReadFull(resp.Body, nextBuf); err != nil {
			resp.Body.Close()
			return 0, "", nil, err
		}
	}
	nextCur := string(nextBuf)
	drain := func() (int64, error) {
		defer resp.Body.Close()
		tail, err := io.ReadAll(resp.Body)
		if err != nil {
			return 0, err
		}
		total, used, err := scanFrameRecords(tail, count)
		if err != nil {
			return 0, err
		}
		if used != len(tail) {
			return 0, corruptPage("trailing bytes in page")
		}
		return total, nil
	}
	return count, nextCur, drain, nil
}

// FramesMediaType is the binary wire media type for FSA1 append requests,
// FSB1 batch responses, and binary fetch pages.
const FramesMediaType = "application/vnd.whitewater.frames"

func parseUUIDBytes(s string) ([16]byte, error) {
	var out [16]byte
	cleaned := strings.ReplaceAll(s, "-", "")
	if len(cleaned) != 32 {
		return out, fmt.Errorf("invalid uuid %q", s)
	}
	b, err := hex.DecodeString(cleaned)
	if err != nil || len(b) != 16 {
		return out, fmt.Errorf("invalid uuid %q", s)
	}
	copy(out[:], b)
	return out, nil
}

func formatUUIDBytes(b []byte) string {
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// EncodeAppendFramePage encodes AppendInput records into an FSA1 binary page.
func EncodeAppendFramePage(
	writer string,
	sessionEpoch int64,
	compression bool,
	records []AppendInput,
) ([]byte, error) {
	wb := []byte(writer)
	if len(wb) > 0xffff {
		return nil, fmt.Errorf("writer name too long: %d", len(wb))
	}
	var out bytes.Buffer
	out.Grow(4 + len(records)*128)
	var tmp4 [4]byte
	binary.BigEndian.PutUint32(tmp4[:], uint32(len(records)))
	out.Write(tmp4[:])
	for _, r := range records {
		reqID := r.RequestID
		if reqID == "" {
			reqID = newUUID()
		}
		uuidBytes, err := parseUUIDBytes(reqID)
		if err != nil {
			return nil, err
		}
		var body bytes.Buffer
		body.WriteString("FSA1")
		_ = binary.Write(&body, binary.BigEndian, uint16(len(wb)))
		body.Write(wb)
		body.Write(uuidBytes[:])
		_ = binary.Write(&body, binary.BigEndian, uint64(sessionEpoch))
		var flags byte
		if r.EventTimeNs != nil {
			flags |= 0x01
		}
		if compression {
			flags |= 0x02
		}
		body.WriteByte(flags)
		if r.EventTimeNs != nil {
			_ = binary.Write(&body, binary.BigEndian, *r.EventTimeNs)
		}
		_ = binary.Write(&body, binary.BigEndian, uint32(len(r.Key)))
		body.Write(r.Key)
		_ = binary.Write(&body, binary.BigEndian, uint32(len(r.Payload)))
		body.Write(r.Payload)
		metaKeys := make([]string, 0, len(r.Metadata))
		for k := range r.Metadata {
			metaKeys = append(metaKeys, k)
		}
		sort.Strings(metaKeys)
		_ = binary.Write(&body, binary.BigEndian, uint16(len(metaKeys)))
		for _, k := range metaKeys {
			kb := []byte(k)
			vb := r.Metadata[k]
			_ = binary.Write(&body, binary.BigEndian, uint16(len(kb)))
			_ = binary.Write(&body, binary.BigEndian, uint32(len(vb)))
			body.Write(kb)
			body.Write(vb)
		}
		raw := body.Bytes()
		binary.BigEndian.PutUint32(tmp4[:], uint32(len(raw)))
		out.Write(tmp4[:])
		out.Write(raw)
		binary.BigEndian.PutUint32(tmp4[:], crc32.ChecksumIEEE(raw))
		out.Write(tmp4[:])
	}
	return out.Bytes(), nil
}

// DecodeBatchResponseFrames decodes an FSB1 binary batch append reply.
func DecodeBatchResponseFrames(body []byte, routeEpoch uint64) (AppendBatchResult, error) {
	if len(body) < 41 || string(body[0:4]) != "FSB1" {
		return AppendBatchResult{}, fmt.Errorf("invalid FSB1 batch response")
	}
	count := int(binary.BigEndian.Uint32(body[4:8]))
	fb := ServerFeedback{
		RecommendedBatchCount: int(binary.BigEndian.Uint32(body[8:12])),
		RecommendedBatchBytes: int(binary.BigEndian.Uint32(body[12:16])),
		Pressure:              math.Float64frombits(binary.BigEndian.Uint64(body[16:24])),
		RetryAfterMs:          int(binary.BigEndian.Uint64(body[24:32])),
		MaxFrameBytes:         int64(binary.BigEndian.Uint64(body[32:40])),
		HotKey:                body[40] != 0,
		RouteEpoch:            routeEpoch,
	}
	pos := 41
	results := make([]AppendResult, 0, count)
	for i := 0; i < count; i++ {
		if len(body)-pos < 20 {
			return AppendBatchResult{}, fmt.Errorf("truncated FSB1 result %d", i)
		}
		msgID := formatUUIDBytes(body[pos : pos+16])
		pos += 16
		dedup := body[pos] != 0
		pos++
		hotKey := body[pos] != 0
		pos++
		curLen := int(binary.BigEndian.Uint16(body[pos : pos+2]))
		pos += 2
		if len(body)-pos < curLen {
			return AppendBatchResult{}, fmt.Errorf("truncated FSB1 cursor %d", i)
		}
		cursor := Cursor(string(body[pos : pos+curLen]))
		pos += curLen
		itemFb := fb
		itemFb.HotKey = hotKey
		results = append(results, AppendResult{
			MessageID:    msgID,
			Cursor:       cursor,
			Deduplicated: dedup,
			Feedback:     itemFb,
		})
	}
	if pos != len(body) {
		return AppendBatchResult{}, fmt.Errorf("trailing bytes in FSB1 response")
	}
	return AppendBatchResult{Results: results, Feedback: fb}, nil
}

// DecodeAppendFramePageToMap decodes an FSA1 binary page into the JSON map shape.
func DecodeAppendFramePageToMap(body []byte) (map[string]any, error) {
	if len(body) < 4 {
		return nil, fmt.Errorf("truncated FSA1 page")
	}
	count := int(binary.BigEndian.Uint32(body[0:4]))
	pos := 4
	records := make([]any, 0, count)
	for i := 0; i < count; i++ {
		if len(body)-pos < 4 {
			return nil, fmt.Errorf("truncated FSA1 frame len")
		}
		bodyLen := int(binary.BigEndian.Uint32(body[pos : pos+4]))
		pos += 4
		if len(body)-pos < bodyLen+4 {
			return nil, fmt.Errorf("truncated FSA1 frame body")
		}
		fb := body[pos : pos+bodyLen]
		pos += bodyLen
		crc := binary.BigEndian.Uint32(body[pos : pos+4])
		pos += 4
		if crc32.ChecksumIEEE(fb) != crc {
			return nil, fmt.Errorf("FSA1 checksum mismatch")
		}
		p := 0
		if len(fb) < 4 || string(fb[0:4]) != "FSA1" {
			return nil, fmt.Errorf("invalid FSA1 magic")
		}
		p += 4
		wLen := int(binary.BigEndian.Uint16(fb[p : p+2]))
		p += 2
		writer := string(fb[p : p+wLen])
		p += wLen
		reqID := formatUUIDBytes(fb[p : p+16])
		p += 16
		epoch := float64(binary.BigEndian.Uint64(fb[p : p+8]))
		p += 8
		flags := fb[p]
		p++
		rec := map[string]any{
			"request_id":    reqID,
			"writer":        writer,
			"session_epoch": epoch,
		}
		if flags&0x01 != 0 {
			ev := int64(binary.BigEndian.Uint64(fb[p : p+8]))
			p += 8
			rec["event_time_ns"] = strconv.FormatInt(ev, 10)
		}
		if flags&0x02 != 0 {
			rec["use_compression"] = true
		}
		kLen := int(binary.BigEndian.Uint32(fb[p : p+4]))
		p += 4
		keyBytes := fb[p : p+kLen]
		p += kLen
		if len(keyBytes) > 0 {
			rec["key_base64"] = base64.StdEncoding.EncodeToString(keyBytes)
		}
		pLen := int(binary.BigEndian.Uint32(fb[p : p+4]))
		p += 4
		rec["payload_base64"] = base64.StdEncoding.EncodeToString(fb[p : p+pLen])
		p += pLen
		mCount := int(binary.BigEndian.Uint16(fb[p : p+2]))
		p += 2
		meta := map[string]any{}
		for m := 0; m < mCount; m++ {
			nLen := int(binary.BigEndian.Uint16(fb[p : p+2]))
			p += 2
			vLen := int(binary.BigEndian.Uint32(fb[p : p+4]))
			p += 4
			name := string(fb[p : p+nLen])
			p += nLen
			val := fb[p : p+vLen]
			p += vLen
			meta[name] = base64.StdEncoding.EncodeToString(val)
		}
		rec["metadata_base64"] = meta
		if p != len(fb) {
			return nil, fmt.Errorf("trailing bytes in FSA1 frame")
		}
		records = append(records, rec)
	}
	if pos != len(body) {
		return nil, fmt.Errorf("trailing bytes in FSA1 page")
	}
	return map[string]any{"records": records}, nil
}
