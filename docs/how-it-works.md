# How the Go SDK works

Everything a caller can do enters through `*whitewater.Client` — and
every HTTP call funnels through one internal `transport`. There are no
other network paths. The SDK is **zero-dependency**: UUIDs are
hand-rolled in `newUUID`, JSON is `encoding/json` only.

## Layers

```
*Client ──────────┬─ WCL / WCLWithID / Commands / Healthy  → POST /v1/admin/*
                  ├─ CreateFeed / DescribeFeed / …         → typed WCL builders
                  ├─ Feeds   → *FeedClient                 → /v1/feeds/*, /v1/readers/temporary/fetch
                  ├─ Writer(name, epoch)                   → /v1/writers/append[-batch]
                  ├─ Reader(name)                          → /v1/readers/open|fetch|ack|close
                  └─ SubscriptionMember(name)              → /v1/subscriptions/members/*
       │                      │
    transport            wire.go / models.go
  (endpoints,         (request building,
   auth, errors)       response mapping)
```

Every method takes a `context.Context` — cancellation and deadlines
propagate to the wire.

### `Transport`

Holds the endpoint list and API key. `post`/`get` round-robin the
endpoints, attach `authorization: Bearer <key>`, and map every non-2xx
to a typed `*Error` by the wire `code` field (`errors.go`): `Kind` is
one of `KindStaleSession`, `KindConflict`, `KindLeaseConflict`,
`KindRefused`, `KindUnavailable` (unreachable/timeout), or
`KindAmbiguous` (5xx without a code — the server may or may not have
applied the write; **retry with the same `request_id`**, never a new
one).

### `Wire`

The only place request bodies are built and responses decoded. Keys,
payloads, and metadata values are base64 `[]byte`; `event_time_ns`/
`ingest_time_ns` are `int64` nanoseconds on decimal strings. `Cursor`
is `type Cursor string` — opaque, never parsed or ordered.

## Resource management — two doors, one room

`c.WCL(ctx, script)` sends raw WCL to `POST /v1/admin/wcl`. The typed
methods are thin builders over it — but they hang off `Domain`, not
the client: `shop.CreateFeed(ctx, "orders")` serializes
`CREATE FEED shop.orders` and calls `WCL` internally. The Domain is
the only front door — Feeds, Writers, Readers, Subscriptions, Pipes,
StateStores and Indexes are always declared inside one.

Two validators run before interpolation, returning an `error` locally:

- `dottedName` — domains/feeds: `^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$`,
  ≤512 bytes.
- `resourceName` — writers/readers/subscriptions/roles:
  `^[A-Za-z][A-Za-z0-9_-]{0,127}$`.

`ReaderStart` supplies `START AT` positions: `StartBeginning()`,
`StartNow()`, `StartCursor(c)` (quotes escaped), `StartTimestampNs(ns)`.

Every management call returns `ControlExecution` — `RequestID`,
`Revision`, `Authority`, `Warning`, and one `StatementResult` per WCL
statement.

### WCL by example

Raw script — several statements commit as one request (`WCLWithID`
supplies the deduplicating `request_id` explicitly):

```go
exec, err := c.WCL(ctx, `
    CREATE DOMAIN shop;
    CREATE FEED shop.orders;
    CREATE WRITER orders.writer TO shop.orders;
    OPEN WRITER SESSION orders.writer;
    CREATE READER audit FROM shop.orders START AT BEGINNING;
    SHOW FEEDS;
`)
```

The same calls through the typed builders — each serializes one WCL
statement and calls `WCL` internally, with every name resolved inside
the Domain:

```go
shop, _ := c.CreateDomain(ctx, "shop")             // CREATE DOMAIN shop;
shop, _  = c.GetDomain(ctx, "shop")                // verifies + materializes
shop.CreateFeed(ctx, "orders")                     // CREATE FEED shop.orders;
shop.CreateWriterFeed(ctx, "writer", whitewater.Rel("orders"))
shop.OpenWriterSession(ctx, "writer")              // epoch comes back in .Data
shop.CreateReaderFeed(ctx, "audit", whitewater.Rel("orders"),
    whitewater.StartBeginning())
shop.DescribeFeed(ctx, "orders")                   // DESCRIBE FEED shop.orders;
shop.SeekReader(ctx, "audit", whitewater.StartNow())  // SEEK READER ... TO NOW;
shop.DropFeed(ctx, "orders")                       // DROP FEED shop.orders;
```

Relative names compose inside the Domain (`"orders"` → `shop.orders`);
for cross-Domain endpoints — a Subscription's source Feed, a Pipe's
output — pass a handle from the other Domain or
`whitewater.Abs("other.events")` as the `ScopedRef`.

`c.Commands` is the second door — the typed JSON command path for what
WCL does not spell. Declaring a StateStore with named keys is the
current example (there is no `DEFINE STATESTORE` WCL statement yet):

```go
c.Commands(ctx, []map[string]any{{
    "command": "define_state_store",
    "name":    "accounts.employees",
    "source":  map[string]any{"kind": "manual"},
    "named_keys": []map[string]any{
        {"name": "passport", "unique": true},
        {"name": "department", "unique": false},
    }},
})
```

(`c.StateStores.Define(ctx, spec, "")` posts exactly this body for
you.) `DROP` is spelled in WCL for every resource including stores:
`c.WCL(ctx, "DROP STATESTORE accounts.employees")` ≡ `store.Drop(ctx)`.

## Domains — strongly-typed navigation

`client.Domain(name)` / `client.GetDomain(ctx, name)` return a
strongly-typed handle that composes relative names (`"orders"` ->
`shop.orders`) and caches catalog views (`Feeds`, `Readers`, `Writers`,
`Subscriptions`, `Pipes`, `Indexes`, `StateStores`).

### Fluent Readers and Writers

`domain.CreateReader(feed)` and `domain.CreateWriter(feed)` return
builders that declare the resource idempotently and open a session with
the Feed's codecs bound (`ReaderID`, `ReaderStartPoint`, `MaxPageSize`,
`WriterID`, `Open`).

## Reading

Three shapes, in increasing durability:

1. **`c.Feeds.Records(ctx, feed, limit, after)`** — one-shot committed
   history.
2. **`c.Feeds.TemporaryFetch(ctx, feed, options)`** — anonymous
   ephemeral reader; `tail` + `wait_ms` is a server-side long-poll
   returning early when records arrive. Continue with `NextCursor`,
   never the last record's cursor.
3. **`domain.Reader(name)`** — durable independent cursor:
   `Open` → `Fetch` → `Ack(deliveredCursor)` → `Close`. Progress
   survives restarts.

Two managed wrappers sit on top of those primitives:

- **`Feeds.Load(ctx, feed, start, sink)`** — one-shot bulk read:
  pages `TemporaryFetch` from `ReaderStart` until the frontier is
  drained; `sink` is any `func([]Record) error`.
- **`Domain.StateStore(relative)` / `NewStateStore(relative)`** — the
  thin facade over the node-side StateStore (durable, RF3, Fjall):
  declare with `domain.DefineStateStore(ctx, spec, source)` after
  `AddUniqueKey`/`AddNonUniqueKey` (up to 10 named secondary keys), then
  `Put(key, payload, named, mutationID)` with typed values,
  `Get(key, strict, waitMs)`, `GetBy(namedKey, value, ...)` (non-unique
  — `StoreRows`), `Delete`, `Iterate`/`Page`, `Clear`, `Drop`. The
  facade holds no rows; reads carry freshness evidence (`AppliedSeq`/
  `CommittedSeq`/`Behind`/`ServedBy`).
- **`domain.Subscribe(ctx, reader, feed, start, onRecords, onError)`** —
  a durable consume loop on a background goroutine: provisions the
  Reader when missing, then `Open` → [`Fetch` → `onRecords` → `Ack`] →
  `Close`. Transient errors retry; stale sessions and hard refusals
  terminate via `onError`/`sub.Err()`. `sub.Close()` (or ctx cancel)
  stops it.

`c.SubscriptionMember(sub)` is the lease vocabulary for cooperating
consumers: `Join` → `Claim`/`Renew`/`Release` → `Fetch` → `Ack`.

## Writing

- **Named session**: `c.OpenWriterSession(ctx, name)` returns a
  `session_epoch` in `Results[0].Data`; bind `c.Writer(name, epoch)`
  and `Append` with a stable `RequestID` per logical write.
- **Range-affine owner-direct batching**: `WriterSessionClient` caches
  `range_routes` and `route_epoch` from `OPEN WRITER SESSION`, partitions
  multi-range `AppendBatch` calls by 16-byte BLAKE3 `KeyToken` directly
  to each range's Append Owner, and refreshes routes via
  `POST /v1/writers/routes` whenever `Feedback.RouteEpoch` advances.
- **Auto-tune & virtual clock**: `PredictiveAutoTuner` and `VirtualClock`
  ("time machine") adapt batch cap and linger from observed arrival
  rate, a `[0.0, 1.0]` performance slider, server
  `QueueDepth`/`CommitLatencyUs` feedback, and a 96-slot daily load
  curve.
- **Ad-hoc**: `c.Feeds.Append(ctx, feed, record)` — ephemeral writer
  identity; same request-id dedup rule.

## Testing

Unit tests stub the wire with `net/http/httptest`, asserting
serialized statements and response mapping — no live Riverbed
required. `conformance_test.go` replays the shared
`sdk/spec/conformance` fixtures when `WHITEWATER_ENDPOINTS` +
`WHITEWATER_SPEC_DIR` are set; skipped otherwise.
