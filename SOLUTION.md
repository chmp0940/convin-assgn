# SOLUTION.md

## What was broken, and why

Four bugs were found, each traceable to a specific incident symptom.

---

### Bug 1 — Data race in `stats.Cache.Record()` (missing write lock)

`cache.go` defined a `sync.RWMutex` but `Record()` acquired no lock at all — only
`Get()` used the mutex. Under concurrent webhook deliveries, multiple goroutines
simultaneously wrote to the shared map, which is undefined behaviour in Go and
will either panic or silently corrupt call counts. The race detector (`go test
-race ./...`) reports this immediately.

**Fix:** `Record()` now takes the write lock (`mu.Lock`) for the duration of the
map access.

---

### Bug 2 — `processRecording` goroutine used the HTTP request context

```go
// BEFORE
go func() {
    if err := s.processRecording(ctx, rec); err != nil {
        // TODO: handle   ← error silently dropped
    }
}()
```

`ctx` is the context of the incoming HTTP request. Go's `net/http` cancels that
context the moment the handler returns — which happens milliseconds after
launching the goroutine, long before the 50 ms `time.Sleep` in
`processRecording` finishes. Every subsequent `MarkRecordingProcessed` query
failed with a context-cancelled error that was silently swallowed. This is
exactly why "recordings never get marked processed" and "nothing in the logs."

**Fix:** Use `context.WithoutCancel(ctx)` (Go 1.21+) to create a context that
carries the same values but is not linked to the request's cancellation. Errors
from the goroutine are now logged.

---

### Bug 3 — Graceful shutdown abandoned in-flight goroutines

`srv.Shutdown()` waits for HTTP connections to drain, but nothing tracked the
background goroutines. The moment `Shutdown` returned, `main()` exited and the
OS killed every still-running goroutine. Any call whose recording was being
processed during a deploy would have its `recording_processed` flag silently
left as `false`. This is exactly "every time we deploy, whatever was in flight
seems to just disappear."

**Fix:** `Service` now holds a `sync.WaitGroup`. Each goroutine calls
`wg.Add(1)` before launch and `wg.Done()` on exit. A new `Service.Wait()` method
exposes the wait group. `main.go` calls `svc.Wait()` after `srv.Shutdown()`
returns, ensuring no goroutines are killed mid-flight.

---

### Bug 4 — Deduplication was a non-atomic check-then-act; `event_id` had no UNIQUE constraint

The old flow was:

```
1. SELECT 1 FROM events WHERE event_id = $1   -- EventExists
2. INSERT INTO events ...                      -- InsertEvent
```

Between steps 1 and 2 there is a window where two concurrent identical
redeliveries can both observe absence and both insert. Worse, the `events`
table only had a plain index on `event_id`, not a `UNIQUE` constraint, so the
database applied no enforcement. The result was duplicate rows and
double-counted `account_stats`.

**Fix (two-part):**

1. Migration `002_unique_event_id.sql` promotes the plain index to a `UNIQUE`
   constraint via `ALTER TABLE events ADD CONSTRAINT events_event_id_unique
   UNIQUE (event_id)`.

2. `InsertEventIfNotExists` replaces `EventExists` + `InsertEvent`:

   ```sql
   INSERT INTO events (...) VALUES (...)
   ON CONFLICT (event_id) DO NOTHING
   ```

   `pgx` returns the number of rows affected. If it is 0, a duplicate was
   detected and the rest of `Ingest` is skipped. This is a single round-trip
   and is atomic — no window between check and act.

---

## Why this deduplication strategy over the alternatives

| Option | Verdict |
|---|---|
| `SELECT` then `INSERT` (original) | Rejected — TOCTOU race; not safe under concurrent redeliveries |
| Redis `SET NX` with TTL | Rejected — adds a network hop and a dependency; Redis by default does not persist data, so a restart could lose dedup state and let a redelivery through |
| Catch `pgx` unique-violation error | Works but requires parsing error codes; less readable than an explicit `ON CONFLICT` clause |
| **`INSERT ... ON CONFLICT DO NOTHING` + `UNIQUE` constraint** | **Chosen** — single round-trip, atomic at the database level, leverages the storage layer we already trust for durability |

Redis is still connected and available; a natural next use would be rate-limiting
or a distributed lock across multiple replicas — but for idempotency the
database is the right tool because it is already the source of truth for events.

---

## What would change at 10,000 webhooks/second

At that scale the bottleneck shifts to the database write path.

1. **Horizontal service replicas** — The service is already stateless apart from
   the in-memory `stats.Cache`. At high throughput, the cache diverges between
   replicas. Either drop the cache (always read from Postgres) or replace it
   with a shared Redis counter (`INCR`/`HINCRBYFLOAT`) that all replicas write
   to atomically.

2. **Write batching** — Instead of one `INSERT` per webhook, buffer deliveries
   for a short window (e.g. 5–10 ms) and insert them in a single `COPY` or
   multi-row `INSERT ... ON CONFLICT DO NOTHING`. This collapses thousands of
   round-trips into one.

3. **Decouple ingestion from processing** — Push accepted events onto a Kafka
   or NATS topic. The HTTP layer only writes to the queue (fast). Separate
   worker processes consume from the queue, handle recording downloads, and
   update stats. The queue provides natural back-pressure and replay.

4. **Postgres connection pool tuning** — At 10 k RPS a single Postgres instance
   will saturate. Add a PgBouncer in transaction-pooling mode in front of the
   pool, and consider partitioning `events` by time (monthly ranges) so old data
   can be archived without locking.

5. **Index write amplification** — The `UNIQUE` index on `event_id` is a B-tree
   that must be updated on every insert. At very high insert rates, consider
   storing the dedup set in Redis with a TTL equal to the provider's maximum
   retry window (e.g. 24 h), falling back to the database only for the cold
   path. This keeps the B-tree smaller and eliminates many index writes.
