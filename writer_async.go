package whitewater

import (
	"context"
	"time"
)

// Defaults for the coalescing write pipeline — one Writer batches
// queued Write calls into append-batch commits by linger and count.
const (
	defaultWriteLinger         = 5 * time.Millisecond
	defaultWriteMaxBatchRecord = 256
	writeQueueCapacity         = 4096
	writeRetryBackoff          = 100 * time.Millisecond
	writeMaxAttempts           = 3
	writeSenderPoll            = 50 * time.Millisecond
)

// WriteResult is one queued write's delivery outcome — the same ack
// payload Append returns: MessageID, Cursor, Deduplicated, Durability
// (majority commit).
type WriteResult struct {
	AppendResult
	Err error
}

// pendingWrite is one queued record plus its result channel.
type pendingWrite struct {
	input  AppendInput
	result chan WriteResult
}

// FeedWriter.Write queues one record for the coalescing sender and
// returns a buffered channel that receives exactly one WriteResult —
// the always-async write path. The sender batches queued records by
// linger and count into append-batch commits; Append/AppendAll remain
// the manual forms. The channel is buffered so the sender never
// blocks on a gone caller.
//
//	res := <-writer.Write(ctx, "order-42", order)
//	if res.Err != nil { ... }
//	fmt.Println(res.AppendResult.MessageID)
func (w *FeedWriter[K, V]) Write(
	ctx context.Context, key K, value V,
) <-chan WriteResult {
	return w.WriteEvent(ctx, FeedEvent[K, V]{Key: &key, Value: value})
}

// WriteEvent queues one typed event — pin RequestID for caller-driven
// retries (identical retries dedupe server-side).
func (w *FeedWriter[K, V]) WriteEvent(
	ctx context.Context, event FeedEvent[K, V],
) <-chan WriteResult {
	result := make(chan WriteResult, 1)
	input, err := w.wire(event)
	if err != nil {
		result <- WriteResult{Err: err}
		return result
	}
	if err := w.session.validateWrite(ctx, input.Key, input.Payload); err != nil {
		result <- WriteResult{Err: err}
		return result
	}
	// Pin the stable request identity at enqueue: resubmits after a
	// StaleSession reopen carry the same id and dedupe server-side.
	if input.RequestID == "" {
		input.RequestID = newUUID()
	}
	// Check-and-enqueue runs under senderMu so a concurrent Close
	// either fails the write (closed flag already set) or the sender
	// drain provably sees it before exiting.
	w.senderMu.Lock()
	if w.closed {
		w.senderMu.Unlock()
		result <- WriteResult{Err: ErrWriterClosed}
		return result
	}
	if w.sender == nil {
		w.sender = w.newSender(ctx)
	}
	select {
	case w.sender.pending <- pendingWrite{input: input, result: result}:
	case <-ctx.Done():
		w.senderMu.Unlock()
		result <- WriteResult{Err: ctx.Err()}
		return result
	}
	w.senderMu.Unlock()
	return result
}

// Pending reports queued-not-yet-delivered writes — diagnostics only.
func (w *FeedWriter[K, V]) Pending() int {
	w.senderMu.Lock()
	defer w.senderMu.Unlock()
	if w.sender == nil {
		return 0
	}
	return len(w.sender.pending)
}

// Close flushes queued writes, delivers them, then stops the sender —
// writes queued before Close still complete; later writes fail with
// ErrClosed.
func (w *FeedWriter[K, V]) Close(ctx context.Context) error {
	w.senderMu.Lock()
	w.closed = true
	sender := w.sender
	w.sender = nil
	w.senderMu.Unlock()
	if sender == nil {
		return nil
	}
	close(sender.stop)
	select {
	case <-sender.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return sender.err
}

// Linger sets the coalescing window before the first Write — like
// Java's .linger(Duration) builder knob (default 5ms).
func (w *FeedWriter[K, V]) Linger(d time.Duration) *FeedWriter[K, V] {
	return &FeedWriter[K, V]{
		session:  w.session,
		keyCodec: w.keyCodec, valueCodec: w.valueCodec,
		reopen: w.reopen,
		linger: d, maxBatch: w.maxBatch,
	}
}

// MaxBatchRecords caps one coalesced commit (default 256).
func (w *FeedWriter[K, V]) MaxBatchRecords(n int) *FeedWriter[K, V] {
	return &FeedWriter[K, V]{
		session:  w.session,
		keyCodec: w.keyCodec, valueCodec: w.valueCodec,
		reopen: w.reopen,
		linger: w.linger, maxBatch: n,
	}
}

// newSender launches the coalescing goroutine — caller holds
// senderMu. Options set after the sender starts do not apply.
func (w *FeedWriter[K, V]) newSender(ctx context.Context) *writerSender {
	linger := w.linger
	if linger <= 0 {
		linger = defaultWriteLinger
	}
	maxBatch := w.maxBatch
	if maxBatch <= 0 {
		maxBatch = defaultWriteMaxBatchRecord
	}
	sender := &writerSender{
		session:  w.session,
		reopen:   w.reopen,
		pending:  make(chan pendingWrite, writeQueueCapacity),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		linger:   linger,
		maxBatch: maxBatch,
	}
	go sender.run(ctx)
	return sender
}

// writerSender is the per-writer coalescing goroutine: drains the
// queue into append-batch commits, rebinds a fresh epoch on
// StaleSession, and retries transient failures bounded-ly.
type writerSender struct {
	session  *WriterSessionClient
	reopen   func(context.Context) (*WriterSessionClient, error)
	pending  chan pendingWrite
	stop     chan struct{}
	done     chan struct{}
	linger   time.Duration
	maxBatch int
	err      error // first terminal failure, kept for Close
}

func (s *writerSender) run(ctx context.Context) {
	defer close(s.done)
	batch := make([]pendingWrite, 0, s.maxBatch)
	timer := time.NewTimer(s.linger)
	timer.Stop()
	defer timer.Stop()
	for {
		// Block for the first record; a stop with an empty queue exits.
		var first pendingWrite
		select {
		case first = <-s.pending:
		case <-s.stop:
			if len(s.pending) == 0 {
				return
			}
			first = <-s.pending
		case <-ctx.Done():
			return
		}
		batch = append(batch, first)
		// Linger window: keep draining until the batch fills or the
		// window expires.
		timer.Reset(s.linger)
	lingering:
		for len(batch) < s.maxBatch {
			select {
			case next := <-s.pending:
				batch = append(batch, next)
			case <-timer.C:
				break lingering
			case <-s.stop:
				break lingering
			case <-ctx.Done():
				break lingering
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		s.deliver(ctx, batch)
		batch = batch[:0]
	}
}

// deliver posts one append-batch commit with the Java parity retry
// contract: StaleSession rebinds a fresh epoch and resubmits (stable
// request identities dedupe server-side), Unavailable/Ambiguous retry
// bounded-ly, and a definitive refusal fails the batch whole.
func (s *writerSender) deliver(ctx context.Context, batch []pendingWrite) {
	inputs := make([]AppendInput, 0, len(batch))
	for _, pending := range batch {
		inputs = append(inputs, pending.input)
	}
	var results []AppendResult
	var failure error
	for attempt := 0; attempt < writeMaxAttempts; attempt++ {
		outcome, err := s.session.AppendBatch(ctx, inputs)
		switch {
		case err == nil:
			if len(outcome.Results) != len(batch) {
				failure = ErrBatchCoverage
				attempt = writeMaxAttempts
				continue
			}
			results = outcome.Results
			failure = nil
			attempt = writeMaxAttempts
		case IsStaleSession(err):
			failure = err
			rebound, rebind := s.reopen(ctx)
			if rebind != nil {
				failure = rebind
				if attempt+1 >= writeMaxAttempts {
					attempt = writeMaxAttempts
					continue
				}
				s.pause(ctx)
				continue
			}
			s.session = rebound
		case IsUnavailable(err) || IsAmbiguous(err):
			failure = err
			if attempt+1 >= writeMaxAttempts {
				attempt = writeMaxAttempts
				continue
			}
			s.pause(ctx)
		default:
			failure = err
			attempt = writeMaxAttempts
		}
	}
	if failure != nil {
		if s.err == nil {
			s.err = failure
		}
		for _, pending := range batch {
			pending.result <- WriteResult{Err: failure}
		}
		return
	}
	for index, pending := range batch {
		pending.result <- WriteResult{AppendResult: results[index]}
	}
}

func (s *writerSender) pause(ctx context.Context) {
	backoff := time.NewTimer(writeRetryBackoff)
	defer backoff.Stop()
	select {
	case <-backoff.C:
	case <-ctx.Done():
	}
}
