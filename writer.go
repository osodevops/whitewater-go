package whitewater

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"sync"
)

type writerRouteEntry struct {
	endExclusive *[16]byte
	ownerBase    string
}

type writerRouteState struct {
	mu     sync.RWMutex
	epoch  uint64
	routes []writerRouteEntry
}

// AppendInput is one record in a Writer append or batch.
type AppendInput struct {
	// RequestID deduplicates the record on the server; zero value
	// generates a fresh UUID.
	RequestID   string
	Key         []byte
	Payload     []byte
	EventTimeNs *int64
	Metadata    map[string][]byte
}

// WriterSessionClient is one named-Writer session: idempotent appends
// fenced by sessionEpoch.
type WriterSessionClient struct {
	transport    *transport
	writer       string
	sessionEpoch int64
	compression  bool
	jsonAppends  bool
	routes       *writerRouteState
}

func (w *WriterSessionClient) UseCompression(enabled bool) *WriterSessionClient {
	configured := *w
	configured.compression = enabled
	return &configured
}

func (w *WriterSessionClient) UseBinary(enabled bool) *WriterSessionClient {
	configured := *w
	configured.jsonAppends = !enabled
	return &configured
}

func (w *WriterSessionClient) UseJSON(enabled bool) *WriterSessionClient {
	return w.UseBinary(!enabled)
}

// Append issues one idempotent append; the same RequestID dedups.
func (w *WriterSessionClient) validateWrite(ctx context.Context, key, payload []byte) error {
	if feed := w.transport.schemaRegistry.feedForWriter(w.writer); feed != "" {
		return w.transport.schemaRegistry.ValidateResourceWrite(ctx, feed, key, payload)
	}
	return nil
}

func (w *WriterSessionClient) Append(
	ctx context.Context, input AppendInput,
) (AppendResult, error) {
	if err := w.validateWrite(ctx, input.Key, input.Payload); err != nil {
		return AppendResult{}, err
	}
	requestID := input.RequestID
	if requestID == "" {
		requestID = newUUID()
	}
	body := encodeAppendRequest(requestID, w.writer, w.sessionEpoch,
		input.Key, input.Payload, input.EventTimeNs, input.Metadata)
	if w.compression {
		body["use_compression"] = true
	}
	raw, err := w.transport.post(ctx, "/v1/writers/append", body)
	if err != nil {
		return AppendResult{}, err
	}
	response, err := decodeBody(raw)
	if err != nil {
		return AppendResult{}, err
	}
	return decodeAppendResult(response), nil
}

// AppendBatch issues one epoch-fenced batch; each record carries its
// own RequestID.
func (w *WriterSessionClient) ensureRouteState() *writerRouteState {
	if w.routes == nil {
		w.routes = &writerRouteState{}
	}
	return w.routes
}

// RouteEpoch returns the cached Feed route-version token.
func (w *WriterSessionClient) RouteEpoch() uint64 {
	if w.routes == nil {
		return 0
	}
	w.routes.mu.RLock()
	defer w.routes.mu.RUnlock()
	return w.routes.epoch
}

// RefreshRoutes refreshes the cached Active Range route table from POST /v1/writers/routes.
func (w *WriterSessionClient) RefreshRoutes(ctx context.Context) (uint64, error) {
	raw, err := w.transport.post(ctx, "/v1/writers/routes", map[string]any{"writer": w.writer})
	if err != nil {
		return 0, err
	}
	w.applyRouteJSON(raw)
	return w.RouteEpoch(), nil
}

func (w *WriterSessionClient) applyRouteJSON(raw json.RawMessage) {
	if len(raw) == 0 || w.transport == nil {
		return
	}
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		return
	}
	epoch := uint64(intField(object, "route_epoch"))
	arr, ok := object["range_routes"].([]any)
	if !ok {
		arr, ok = object["routes"].([]any)
	}
	if !ok || len(arr) == 0 {
		return
	}
	entries := make([]writerRouteEntry, 0, len(arr))
	for _, item := range arr {
		node, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var endPtr *[16]byte
		if endStr := stringField(node, "end_exclusive"); len(endStr) == 32 {
			if decoded, err := hex.DecodeString(endStr); err == nil && len(decoded) == 16 {
				var b [16]byte
				copy(b[:], decoded)
				endPtr = &b
			}
		}
		// An owner no configured endpoint reports stays "" — the batch goes
		// to any Node, which forwards. Names are never guessed.
		ownerBase := w.transport.endpointForNode(stringField(node, "owner"))
		entries = append(entries, writerRouteEntry{endExclusive: endPtr, ownerBase: ownerBase})
	}
	state := w.ensureRouteState()
	state.mu.Lock()
	state.epoch = epoch
	state.routes = entries
	state.mu.Unlock()
}

func selectWriterRoute(routes []writerRouteEntry, key []byte) int {
	if len(routes) <= 1 || len(key) == 0 {
		return 0
	}
	tok := KeyToken(key)
	for i, r := range routes {
		if r.endExclusive == nil || bytes.Compare(tok[:], r.endExclusive[:]) < 0 {
			return i
		}
	}
	return len(routes) - 1
}

func (w *WriterSessionClient) AppendBatch(
	ctx context.Context, records []AppendInput,
) (AppendBatchResult, error) {
	var cachedEpoch uint64
	var routes []writerRouteEntry
	if w.routes != nil {
		w.routes.mu.RLock()
		cachedEpoch = w.routes.epoch
		routes = w.routes.routes
		w.routes.mu.RUnlock()
	}
	if len(routes) > 1 && len(records) > 1 {
		idxBuckets := make([][]int, len(routes))
		recBuckets := make([][]AppendInput, len(routes))
		for i, r := range records {
			rIdx := selectWriterRoute(routes, r.Key)
			idxBuckets[rIdx] = append(idxBuckets[rIdx], i)
			recBuckets[rIdx] = append(recBuckets[rIdx], r)
		}
		nonEmpty := 0
		for _, b := range recBuckets {
			if len(b) > 0 {
				nonEmpty++
			}
		}
		if nonEmpty > 1 {
			ordered := make([]AppendResult, len(records))
			var lastFeedback ServerFeedback
			for rIdx, subRecords := range recBuckets {
				if len(subRecords) == 0 {
					continue
				}
				sub, err := w.sendSubBatch(ctx, routes[rIdx].ownerBase, subRecords, cachedEpoch)
				if err != nil {
					return AppendBatchResult{}, err
				}
				lastFeedback = sub.Feedback
				for j, origIdx := range idxBuckets[rIdx] {
					ordered[origIdx] = sub.Results[j]
				}
			}
			return AppendBatchResult{Results: ordered, Feedback: lastFeedback}, nil
		}
	}
	target := ""
	if len(routes) > 0 && len(records) > 0 {
		target = routes[selectWriterRoute(routes, records[0].Key)].ownerBase
	}
	return w.sendSubBatch(ctx, target, records, cachedEpoch)
}

func (w *WriterSessionClient) sendSubBatch(
	ctx context.Context, target string, records []AppendInput, cachedEpoch uint64,
) (AppendBatchResult, error) {
	prepared := make([]AppendInput, len(records))
	for i, input := range records {
		if err := w.validateWrite(ctx, input.Key, input.Payload); err != nil {
			return AppendBatchResult{}, err
		}
		if input.RequestID == "" {
			input.RequestID = newUUID()
		}
		prepared[i] = input
	}
	if !w.jsonAppends {
		if page, encErr := EncodeAppendFramePage(w.writer, w.sessionEpoch, w.compression, prepared); encErr == nil {
			var err error
			var raw []byte
			var routeEpoch uint64
			if target != "" {
				raw, _, routeEpoch, err = w.transport.postFramesOn(ctx, target, "/v1/writers/append-batch", page)
				if err != nil && IsUnavailable(err) {
					raw, _, routeEpoch, err = w.transport.postFramesOn(ctx, "", "/v1/writers/append-batch", page)
				}
			} else {
				raw, _, routeEpoch, err = w.transport.postFramesOn(ctx, "", "/v1/writers/append-batch", page)
			}
			if err != nil {
				return AppendBatchResult{}, err
			}
			if len(raw) >= 4 && string(raw[:4]) == "FSB1" {
				res, err := DecodeBatchResponseFrames(raw, routeEpoch)
				if err != nil {
					return AppendBatchResult{}, err
				}
				if res.Feedback.RouteEpoch > 0 && cachedEpoch > 0 && res.Feedback.RouteEpoch != cachedEpoch {
					_, _ = w.RefreshRoutes(ctx)
				}
				return res, nil
			}
			body, err := decodeBody(json.RawMessage(raw))
			if err != nil {
				return AppendBatchResult{}, err
			}
			return w.decodeBatchJSONBody(ctx, body, cachedEpoch, routeEpoch), nil
		}
	}
	wire := make([]map[string]any, 0, len(prepared))
	for _, input := range prepared {
		body := encodeAppendRequest(input.RequestID, w.writer, w.sessionEpoch,
			input.Key, input.Payload, input.EventTimeNs, input.Metadata)
		if w.compression {
			body["use_compression"] = true
		}
		wire = append(wire, body)
	}
	payload := map[string]any{"records": wire}
	var raw json.RawMessage
	var err error
	if target != "" {
		raw, err = w.transport.postOn(ctx, target, "/v1/writers/append-batch", payload)
		if err != nil && IsUnavailable(err) {
			raw, err = w.transport.post(ctx, "/v1/writers/append-batch", payload)
		}
	} else {
		raw, err = w.transport.post(ctx, "/v1/writers/append-batch", payload)
	}
	if err != nil {
		return AppendBatchResult{}, err
	}
	body, err := decodeBody(raw)
	if err != nil {
		return AppendBatchResult{}, err
	}
	return w.decodeBatchJSONBody(ctx, body, cachedEpoch, 0), nil
}

func (w *WriterSessionClient) decodeBatchJSONBody(
	ctx context.Context, body map[string]any, cachedEpoch, headerRouteEpoch uint64,
) AppendBatchResult {
	var results []AppendResult
	if array, ok := body["results"].([]any); ok {
		for _, item := range array {
			if object, ok := item.(map[string]any); ok {
				results = append(results, decodeAppendResult(object))
			}
		}
	}
	feedbackMap, _ := body["feedback"].(map[string]any)
	fb := decodeFeedback(feedbackMap)
	if fb.RouteEpoch == 0 && headerRouteEpoch > 0 {
		fb.RouteEpoch = headerRouteEpoch
	}
	if fb.RouteEpoch > 0 && cachedEpoch > 0 && fb.RouteEpoch != cachedEpoch {
		_, _ = w.RefreshRoutes(ctx)
	}
	return AppendBatchResult{Results: results, Feedback: fb}
}
