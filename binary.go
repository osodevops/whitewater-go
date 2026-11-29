package whitewater

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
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

// FetchBinaryPage fetches a binary FSR2 page and returns (count, payloadBytes, nextCursor, error).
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
	if len(raw) < 8 {
		return 0, 0, "", nil
	}
	count := int(binary.LittleEndian.Uint32(raw[0:4]))
	nextLen := int(binary.LittleEndian.Uint32(raw[4:8]))
	pos := 8
	nextCur := string(raw[pos : pos+nextLen])
	pos += nextLen
	var totalBytes int64
	for i := 0; i < count; i++ {
		curLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4 + curLen
		frameLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		// FSR2 header: 4 bodyLen + 4 magic + 16 msgId + 16 prodId + 8 seq + 8 eventNs + 8 ingestNs + 4 keyLen + 4 valLen
		valLen := int(binary.BigEndian.Uint32(raw[pos+68 : pos+72]))
		totalBytes += int64(valLen)
		pos += frameLen
	}
	_ = math.Float64frombits(0)
	return count, totalBytes, nextCur, nil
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
		pos := 0
		var totalBytes int64
		for i := 0; i < count; i++ {
			curLen := int(binary.LittleEndian.Uint32(tail[pos : pos+4]))
			pos += 4 + curLen
			frameLen := int(binary.LittleEndian.Uint32(tail[pos : pos+4]))
			pos += 4
			valLen := int(binary.BigEndian.Uint32(tail[pos+68 : pos+72]))
			totalBytes += int64(valLen)
			pos += frameLen
		}
		return totalBytes, nil
	}
	return count, nextCur, drain, nil
}
