package whitewater

import "encoding/json"

// Cursor is an opaque stream position. It is never parsed, ordered, or
// fabricated — pass it back to the Riverbed verbatim.
type Cursor string

// Record is one immutable Feed record. EventTimeNs and IngestTimeNs are
// signed 64-bit nanoseconds; on the wire they travel as decimal strings.
type Record struct {
	Cursor       Cursor
	MessageID    string
	ProducerID   string
	Sequence     int64
	EventTimeNs  int64
	IngestTimeNs int64
	Key          []byte
	Payload      []byte
	Metadata     map[string][]byte
}

// ServerFeedback is backpressure guidance the Riverbed returns on writes.
type ServerFeedback struct {
	RecommendedBatchCount int
	RecommendedBatchBytes int
	Pressure              float64
	RetryAfterMs          int
	MaxFrameBytes         int64
	HotKey                bool
	RouteEpoch            uint64
	QueueDepth            uint64
	CommitLatencyUs       uint64
}

// AppendResult is the outcome of one idempotent append.
type AppendResult struct {
	MessageID    string
	Cursor       Cursor
	Deduplicated bool
	Feedback     ServerFeedback
}

// AppendBatchResult pairs per-record results with batch feedback.
type AppendBatchResult struct {
	Results  []AppendResult
	Feedback ServerFeedback
}

// ReaderSession is an opened Reader: sessionEpoch fences every call.
type ReaderSession struct {
	ReaderID           string
	FeedID             string
	SessionEpoch       int64
	Capacity           int
	DeliveredCursor    *Cursor
	AcknowledgedCursor *Cursor
}

// ReaderPage is one fetch: delivered records plus cursor positions.
type ReaderPage struct {
	Records             []Record
	DeliveredCursor     *Cursor
	AcknowledgedCursor  *Cursor
	RecommendedCapacity int
	RetryAfterMs        int
}

// StatementResult is one executed WCL statement. Data is the raw
// per-statement payload, interpreted by callers per statement kind.
type StatementResult struct {
	Statement string
	Message   string
	Data      json.RawMessage
}

// ControlExecution is the committed outcome of a WCL script.
type ControlExecution struct {
	RequestID string
	Revision  int64
	Authority string
	Warning   string
	Results   []StatementResult
}

// Joined is a Subscription membership with its fencing epoch.
type Joined struct {
	MemberID       string
	MemberEpoch    int64
	OwnershipEpoch int64
	Tick           int64
}

// WorkLease is a claimed work item under a bounded lease.
type WorkLease struct {
	WorkID        string
	MemberID      string
	MemberEpoch   int64
	LeaseEpoch    int64
	ExpiresAtTick int64
}

// MemberPage is one member fetch: records plus the frontier to ack.
type MemberPage struct {
	Records        []Record
	Cursor         *Cursor
	Positions      map[string]string
	OwnershipEpoch int64
}

// FeedAppend is one ad-hoc append for POST /v1/feeds/append: the caller
// supplies the writer identity directly instead of holding a named
// Writer session. Identical RequestID retries dedupe server-side.
type FeedAppend struct {
	RequestID       string
	WriterSessionID string
	WriterEpoch     int64
	Sequence        int64
	Key             []byte
	Payload         []byte
	EventTimeNs     *int64
	Metadata        map[string][]byte
}

// TemporaryFetchOptions selects an anonymous temporary Reader fetch.
// After continues after an opaque Cursor; AfterEventTimeNs seeks by
// record event time; NewOnly positions at the current end without
// returning history; Tail plus WaitMs long-polls for newly committed
// records.
type TemporaryFetchOptions struct {
	After            *Cursor
	Limit            int
	NewOnly          bool
	Tail             bool
	WaitMs           int
	AfterEventTimeNs *int64
}

// TemporaryFetchPage is one anonymous fetch: records plus the
// continuation frontier.
type TemporaryFetchPage struct {
	Records    []Record
	NextCursor *Cursor
}

// MaxNamedKeys bounds the named secondary keys one StateStore declares;
// it matches the server declaration budget.
const MaxNamedKeys = 10

// Extractor declares how a feed-sourced StateStore projects one
// committed source record to a named key's typed lookup values — set via
// AddKey's optional argument and applied by server-side replay. Build
// with KeyExtractor, MetadataExtractor, or JsonExtractor; manual stores
// leave it unset and take values on each Put instead.
type Extractor struct {
	kind  string
	name  string
	field string
}

// KeyExtractor projects the source record's application Key.
func KeyExtractor() Extractor { return Extractor{kind: "key"} }

// MetadataExtractor projects a named record Metadata entry.
func MetadataExtractor(name string) Extractor {
	return Extractor{kind: "metadata", name: name}
}

// JsonExtractor projects a dotted JSON-path over the record payload.
func JsonExtractor(field string) Extractor {
	return Extractor{kind: "projection", name: "json", field: field}
}

func (e Extractor) wire() map[string]any {
	switch e.kind {
	case "key":
		return map[string]any{"kind": "key"}
	case "metadata":
		return map[string]any{"kind": "metadata", "name": e.name}
	default:
		return map[string]any{
			"kind": "projection", "extractor": "json", "version": 1, "field": e.field,
		}
	}
}

// NamedKey is one declared secondary key on a StateStore. Non-unique
// keys map a value to every primary row carrying it (the group/list
// lookup); Unique enforces one row per value, arbitrated
// first-committed-wins by the store's journal order. Extractor projects
// values from a source-Feed record — feed-sourced stores only.
type NamedKey struct {
	Name      string
	Unique    bool
	Extractor *Extractor
}

// StoreFreshness is the evidence every StateStore read reports: the
// serving replica's applied and committed journal positions, whether it
// still lags, and which Node served the response.
type StoreFreshness struct {
	AppliedSeq   int64
	CommittedSeq int64
	Behind       bool
	ServedBy     string
}

// StoreRow is one StateStore row: its primary key and payload plus the
// journal cursor it last applied at. Freshness carries the serving
// replica's evidence when the row came from a read.
type StoreRow struct {
	Key           []byte
	Payload       []byte
	AppliedCursor *string
	Freshness     *StoreFreshness
	// Metadata is the optional record Metadata the writing mutation
	// carried — the same writer-supplied key/value bytes Feed records
	// accept. Empty when the row was written without metadata (or the
	// server predates row metadata).
	Metadata map[string][]byte
	// CreatedAtNs is the Unix epoch nanoseconds when the row was first
	// created; zero when the server predates row creation times.
	CreatedAtNs int64
	// UpdatedAtNs is the Unix epoch nanoseconds of the mutation that last
	// wrote the row; zero when the server predates row update times.
	UpdatedAtNs int64
	// UpdateCount is the monotonic per-row write counter (1 on create,
	// incremented on update); zero when the server predates row update counts.
	UpdateCount uint64
}

// StoreRows is a named-key lookup result: every primary row the value
// points at plus the serving replica's freshness evidence.
type StoreRows struct {
	Rows      []StoreRow
	Freshness StoreFreshness
}

// StorePage is one bounded iteration page in primary-key order.
// NextKey continues the scan; PinnedSeq is the serving replica's
// applied journal position the page was pinned to.
type StorePage struct {
	Rows      []StoreRow
	NextKey   []byte
	PinnedSeq int64
	ServedBy  string
}

// MutationResult is a committed StateStore mutation: the journal
// sequence it landed at and whether MutationID deduplicated a retry.
type MutationResult struct {
	StoreID      string
	MutationID   string
	Sequence     int64
	Deduplicated bool
}
