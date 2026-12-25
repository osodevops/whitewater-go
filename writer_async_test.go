package whitewater

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// writerAsyncStub scripts append-batch responses per call and reports
// one result per submitted record, matching the wire contract.
type writerAsyncStub struct {
	mu            sync.Mutex
	calls         []string
	bodies        []map[string]any
	batchScript   []string // queued responses for append-batch
	batchFallback string
}

func newWriterAsyncStub() *writerAsyncStub {
	return &writerAsyncStub{batchFallback: ""}
}

// batchReply returns one result row per submitted record.
func batchReply(records []any) string {
	results := make([]string, 0, len(records))
	for i := range records {
		results = append(results, fmt.Sprintf(
			`{"message_id": "00000000-0000-7000-8000-%012d", "cursor": "c%d", "deduplicated": false}`,
			i+1, i+1))
	}
	return `{"results": [` + strings.Join(results, ",") + `], "feedback": {"recommended_batch_count": 8}}`
}

func (s *writerAsyncStub) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		raw := make([]byte, 0)
		buf := [1024]byte{}
		for {
			n, err := r.Body.Read(buf[:])
			raw = append(raw, buf[:n]...)
			if err != nil {
				break
			}
		}
		if r.Header.Get("Content-Type") == FramesMediaType {
			decoded, _ := DecodeAppendFramePageToMap(raw)
			body = decoded
		} else {
			_ = json.Unmarshal(raw, &body)
		}
		s.mu.Lock()
		s.calls = append(s.calls, r.Method+" "+r.URL.Path)
		s.bodies = append(s.bodies, body)
		status := http.StatusOK
		response := `{}`
		switch r.URL.Path {
		case "/v1/admin/wcl":
			response = wclSessionOK
		case "/v1/writers/append-batch":
			if len(s.batchScript) > 0 {
				next := s.batchScript[0]
				s.batchScript = s.batchScript[1:]
				if strings.HasPrefix(next, "STATUS ") {
					code := "scripted"
					fmt.Sscanf(next, "STATUS %d %s", &status, &code)
					response = fmt.Sprintf(
						`{"error": "scripted", "code": %q}`, code)
				} else {
					response = next
				}
			} else {
				records, _ := body["records"].([]any)
				response = batchReply(records)
			}
		case "/v1/writers/append":
			response = appendOK
		}
		s.mu.Unlock()
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(response))
	}
}

func (s *writerAsyncStub) bodiesFor(path string) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for i, call := range s.calls {
		if strings.HasSuffix(call, " "+path) {
			out = append(out, s.bodies[i])
		}
	}
	return out
}

func (s *writerAsyncStub) count(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, call := range s.calls {
		if strings.HasSuffix(call, " "+path) {
			n++
		}
	}
	return n
}

func openAsyncWriter(t *testing.T, server *httptest.Server) *FeedWriter[string, orderPayload] {
	t.Helper()
	client := NewClient("test-key", []string{server.URL}, 5*time.Second)
	orders, err := typedFeed[orderPayload](client, "orders.events")
	if err != nil {
		t.Fatal(err)
	}
	writer, err := orders.Writer(context.Background(), "ingest")
	if err != nil {
		t.Fatal(err)
	}
	return writer
}

func collectResults(t *testing.T, waits ...<-chan WriteResult) []WriteResult {
	t.Helper()
	out := make([]WriteResult, 0, len(waits))
	for _, wait := range waits {
		select {
		case result := <-wait:
			out = append(out, result)
		case <-time.After(5 * time.Second):
			t.Fatal("write result timed out")
		}
	}
	return out
}

func TestFeedWriterWriteCoalescesIntoOneBatch(t *testing.T) {
	stub := newWriterAsyncStub()
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server).Linger(50 * time.Millisecond)
	defer writer.Close(context.Background())

	pendings := make([]<-chan WriteResult, 0, 3)
	for i := 0; i < 3; i++ {
		pendings = append(pendings, writer.Write(
			context.Background(), fmt.Sprintf("order-%d", i),
			orderPayload{ID: fmt.Sprintf("order-%d", i), Total: i}))
	}
	results := collectResults(t, pendings...)
	for i, result := range results {
		if result.Err != nil {
			t.Fatalf("result %d err = %v", i, result.Err)
		}
		if result.MessageID == "" {
			t.Fatalf("result %d missing message id", i)
		}
	}
	if stub.count("/v1/writers/append-batch") != 1 {
		t.Fatalf("batch calls = %d, want 1 coalesced commit",
			stub.count("/v1/writers/append-batch"))
	}
	batch := stub.bodiesFor("/v1/writers/append-batch")[0]
	records, _ := batch["records"].([]any)
	if len(records) != 3 {
		t.Fatalf("batch records = %d, want 3", len(records))
	}
	for i, record := range records {
		row, _ := record.(map[string]any)
		if row["request_id"] == nil || row["request_id"] == "" {
			t.Fatalf("record %d missing stable request id", i)
		}
	}
}

func TestFeedWriterWriteSplitsOnMaxBatch(t *testing.T) {
	stub := newWriterAsyncStub()
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server).
		Linger(time.Second).MaxBatchRecords(2)
	defer writer.Close(context.Background())

	pendings := make([]<-chan WriteResult, 0, 3)
	for i := 0; i < 3; i++ {
		pendings = append(pendings, writer.Write(
			context.Background(), fmt.Sprintf("order-%d", i),
			orderPayload{ID: "x", Total: i}))
	}
	results := collectResults(t, pendings...)
	for i, result := range results {
		if result.Err != nil {
			t.Fatalf("result %d err = %v", i, result.Err)
		}
	}
	if stub.count("/v1/writers/append-batch") != 2 {
		t.Fatalf("batch calls = %d, want 2 (2+1)",
			stub.count("/v1/writers/append-batch"))
	}
	sizes := []int{}
	for _, body := range stub.bodiesFor("/v1/writers/append-batch") {
		records, _ := body["records"].([]any)
		sizes = append(sizes, len(records))
	}
	if sizes[0] != 2 || sizes[1] != 1 {
		t.Fatalf("batch sizes = %v, want [2 1]", sizes)
	}
}

func TestFeedWriterWriteReopensOnStaleSession(t *testing.T) {
	stub := newWriterAsyncStub()
	// First commit fences the epoch out; the retry under the reopened
	// session succeeds.
	stub.batchScript = []string{`STATUS 409 stale_epoch`}
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server)
	defer writer.Close(context.Background())

	result := <-writer.Write(
		context.Background(), "order-1", orderPayload{ID: "o", Total: 1})
	if result.Err != nil {
		t.Fatalf("write err = %v", result.Err)
	}
	batches := stub.bodiesFor("/v1/writers/append-batch")
	if len(batches) != 2 {
		t.Fatalf("batch calls = %d, want resubmit", len(batches))
	}
	first := batches[0]["records"].([]any)[0].(map[string]any)
	second := batches[1]["records"].([]any)[0].(map[string]any)
	if first["request_id"] != second["request_id"] {
		t.Fatalf("request id changed across retry: %v vs %v",
			first["request_id"], second["request_id"])
	}
	// The stale_epoch body needs the right code to classify.
	if stub.count("/v1/admin/wcl") < 3 {
		t.Fatalf("wcl calls = %d, want create+open+reopen",
			stub.count("/v1/admin/wcl"))
	}
}

func TestFeedWriterWriteRetriesUnavailable(t *testing.T) {
	stub := newWriterAsyncStub()
	stub.batchScript = []string{`STATUS 503`}
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server)
	defer writer.Close(context.Background())

	result := <-writer.Write(
		context.Background(), "order-1", orderPayload{ID: "o", Total: 1})
	if result.Err != nil {
		t.Fatalf("write err = %v", result.Err)
	}
	if stub.count("/v1/writers/append-batch") != 2 {
		t.Fatalf("batch calls = %d, want 1 retry", stub.count("/v1/writers/append-batch"))
	}
}

func TestFeedWriterWriteFailsAllOnRefusal(t *testing.T) {
	stub := newWriterAsyncStub()
	stub.batchScript = []string{`STATUS 400`}
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server).Linger(50 * time.Millisecond)
	defer writer.Close(context.Background())

	pendings := make([]<-chan WriteResult, 0, 2)
	for i := 0; i < 2; i++ {
		pendings = append(pendings, writer.Write(
			context.Background(), "order-1", orderPayload{ID: "o", Total: i}))
	}
	for i, result := range collectResults(t, pendings...) {
		if result.Err == nil {
			t.Fatalf("result %d should fail", i)
		}
	}
}

func TestFeedWriterWriteFailsAllOnCoverageMismatch(t *testing.T) {
	stub := newWriterAsyncStub()
	// Reply covers only one record of the two submitted.
	stub.batchScript = []string{
		`{"results": [{"message_id": "m1", "cursor": "c1", "deduplicated": false}]}`,
	}
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server).Linger(50 * time.Millisecond)
	defer writer.Close(context.Background())

	pendings := make([]<-chan WriteResult, 0, 2)
	for i := 0; i < 2; i++ {
		pendings = append(pendings, writer.Write(
			context.Background(), "order-1", orderPayload{ID: "o", Total: i}))
	}
	for i, result := range collectResults(t, pendings...) {
		if result.Err == nil {
			t.Fatalf("result %d should fail on coverage", i)
		}
		if !strings.Contains(result.Err.Error(), ErrBatchCoverage.Error()) {
			t.Fatalf("result %d err = %v, want ErrBatchCoverage", i, result.Err)
		}
	}
}

func TestFeedWriterCloseFlushesQueuedWrites(t *testing.T) {
	stub := newWriterAsyncStub()
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server).Linger(10 * time.Second)

	pending := writer.Write(
		context.Background(), "order-1", orderPayload{ID: "o", Total: 1})
	if err := writer.Close(context.Background()); err != nil {
		t.Fatalf("close err = %v", err)
	}
	select {
	case result := <-pending:
		if result.Err != nil {
			t.Fatalf("queued write err = %v", result.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued write not flushed by Close")
	}
	if stub.count("/v1/writers/append-batch") != 1 {
		t.Fatalf("batch calls = %d, want flush", stub.count("/v1/writers/append-batch"))
	}
}

func TestFeedWriterWriteAfterCloseFails(t *testing.T) {
	stub := newWriterAsyncStub()
	server := httptest.NewServer(stub.handler())
	defer server.Close()
	writer := openAsyncWriter(t, server)
	if err := writer.Close(context.Background()); err != nil {
		t.Fatalf("close err = %v", err)
	}
	result := <-writer.Write(
		context.Background(), "order-1", orderPayload{ID: "o", Total: 1})
	if result.Err != ErrWriterClosed {
		t.Fatalf("err = %v, want ErrWriterClosed", result.Err)
	}
}
