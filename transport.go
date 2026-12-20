package whitewater

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// transport round-robins the configured Node endpoints, attaches the
// bearer key, and maps (status, code) pairs to typed *Error values.
type transport struct {
	endpoints      []string
	client         *http.Client
	apiKey         string
	next           atomic.Uint32
	schemaRegistry *SchemaRegistry

	identityMu       sync.Mutex
	nodeIdentities   map[string]string // storage_node_id -> configured endpoint
	identitiesProbed time.Time
}

const identityReprobe = 30 * time.Second

// endpointForNode returns the configured endpoint whose GET /health reports
// storageNodeID — how a range owner maps to an address this client can
// reach — or "" when none does (send anywhere; the Node forwards). Probes
// lazily, at most once per 30s.
func (t *transport) endpointForNode(storageNodeID string) string {
	if storageNodeID == "" {
		return ""
	}
	t.identityMu.Lock()
	defer t.identityMu.Unlock()
	if base, ok := t.nodeIdentities[storageNodeID]; ok {
		return base
	}
	if !t.identitiesProbed.IsZero() && time.Since(t.identitiesProbed) < identityReprobe {
		return ""
	}
	if t.nodeIdentities == nil {
		t.nodeIdentities = map[string]string{}
	}
	for _, base := range t.endpoints {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		raw, err := t.roundTripOn(ctx, base, http.MethodGet, "/health", nil)
		cancel()
		if err != nil {
			continue
		}
		var health struct {
			StorageNodeID string `json:"storage_node_id"`
		}
		if json.Unmarshal(raw, &health) == nil && health.StorageNodeID != "" {
			t.nodeIdentities[health.StorageNodeID] = base
		}
	}
	t.identitiesProbed = time.Now()
	return t.nodeIdentities[storageNodeID]
}

func newTransport(endpoints []string, apiKey string, timeout time.Duration) *transport {
	trimmed := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		trimmed = append(trimmed, strings.TrimRight(endpoint, "/"))
	}
	t := &transport{
		endpoints: trimmed,
		apiKey:    apiKey,
		client: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
	t.schemaRegistry = newSchemaRegistry(t)
	return t
}

func (t *transport) endpoint() string {
	return t.endpoints[int(t.next.Add(1))%len(t.endpoints)]
}

func (t *transport) get(ctx context.Context, path string) (json.RawMessage, error) {
	return t.roundTrip(ctx, http.MethodGet, path, nil)
}

func (t *transport) post(ctx context.Context, path string, body any) (json.RawMessage, error) {
	return t.roundTripOn(ctx, t.endpoint(), http.MethodPost, path, body)
}

func (t *transport) postOn(ctx context.Context, base, path string, body any) (json.RawMessage, error) {
	if base == "" {
		base = t.endpoint()
	}
	return t.roundTripOn(ctx, base, http.MethodPost, path, body)
}

func (t *transport) roundTrip(
	ctx context.Context, method, path string, body any,
) (json.RawMessage, error) {
	return t.roundTripOn(ctx, t.endpoint(), method, path, body)
}

func (t *transport) roundTripOn(
	ctx context.Context, base, method, path string, body any,
) (json.RawMessage, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode request: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(
		ctx, method, base+path, reader)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+t.apiKey)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := t.client.Do(request)
	if err != nil {
		return nil, errorOf(KindUnavailable, 0, "",
			"Node unreachable: "+err.Error())
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, errorOf(KindUnavailable, 0, "",
			"response read failed: "+err.Error())
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return json.RawMessage(raw), nil
	}
	var object map[string]any
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &object)
	}
	return nil, mapError(response.StatusCode, object)
}
