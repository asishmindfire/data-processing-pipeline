# Design Report — Data Processing Pipeline

**Author:** Ashish Kumar Sharma
**Date:** 2026-12-08

---

## Design Choices

**Language & Framework**
Go was chosen for its first-class concurrency primitives (goroutines and channels), low memory overhead, and fast compile times. The standard `net/http` library handles the REST API — no framework needed — keeping external dependencies minimal.

**Database**
SQLite via the pure-Go driver `modernc.org/sqlite` was selected for zero-config local development (no C compiler or CGO needed). Job metadata, errors, and results are persisted to a single `.db` file; the schema in `migrations/` is applied at startup. The pool is limited to one connection because SQLite allows a single writer. Swapping to Postgres requires only a driver change and connection string; the `database/sql` query layer is identical.

**Storage Layer**
A write-through cache pattern is used: writes go to both an in-memory map (for O(1) reads) and SQLite (for durability). Because the pipeline goroutine updates a job while API handlers read it, the store never hands out its internal pointers: `Get`/`List` return copies, and changes go through `Update(id, func)` under a `sync.RWMutex`. Live metrics are published as immutable snapshots (memory only, to avoid a DB write per record).

**Job Specification**
Each job carries its own sources, rename rules, aggregation fields, group-by field, export targets, worker counts and timeout. The spec is validated before a job is created, so impossible requests fail fast with `400`.

**API Documentation**
Swagger UI is served at `/swagger/index.html` using `swaggo/swag`, which generates an OpenAPI 2.0 spec from handler annotations — equivalent to `swagger-jsdoc` in Node.js/Express projects.

---

## Concurrency Model

The pipeline is a chain of goroutines connected by buffered channels:

```
Ingestion (1 goroutine/source) → recordsCh
    → Validation (N workers)   → validatedCh
    → Transformation (M workers) → transformedCh
    → Aggregation (workers + merge) → resultCh
    → Export (1 goroutine)
```

Two side-channel goroutines run throughout:
- **Error Collector** — drains `errorCh` and writes to `ErrorStore`
- **Progress Tracker** — drains `progressCh` (record ingested / processed / rejected, stage start / end) and publishes metrics snapshots. It is the only goroutine that touches the metrics, so no locking is needed inside it.

**Fan-out** in validation and transformation: N goroutines all read from the same input channel. Go's channel scheduler distributes work automatically — whichever worker is free picks the next record.

**Fan-in** in aggregation: records are partitioned across worker goroutines for parallel partial aggregation, then a single merge step combines them. Averages are computed from merged totals (not averaged averages) to ensure correctness across unequal chunk sizes.

**Cancellation and timeouts** propagate via `context.Context`. `PATCH /cancel` calls the job's `CancelFunc`; a timeout uses `context.WithTimeout`. Both close `ctx.Done()` in every goroutine. Graceful shutdown relies on three rules:
1. Every stage closes its output channel when it returns (including aggregation, which closes `resultCh` without a value when cancelled), so downstream stages always finish.
2. Every send to a downstream channel is a `select` with `ctx.Done()`, so no goroutine can block forever on a full channel after its reader has stopped. HTTP requests also use the context, so slow sources are interrupted.
3. The engine waits for all stages with a `sync.WaitGroup` before closing the side channels, so nothing sends on a closed channel.

Integration tests cover cancellation before start, cancellation mid-stream, timeouts, and cancelling through the HTTP API, each with a deadline so a regression fails instead of hanging.

---

## Trade-offs

| Decision | Choice | Trade-off |
|---|---|---|
| Database | SQLite | Zero config vs. no concurrent writes at scale |
| Worker pool size | Configurable per job spec | Flexible tuning vs. risk of over-provisioning memory |
| Error handling | Non-blocking side channel | Errors never stall the pipeline vs. slight delay in persistence |
| Aggregation | Two-phase parallel + merge | Correct at scale vs. more complex than single-goroutine fan-in |
| In-memory + DB store | Write-through cache | Fast reads + durability vs. memory grows with job count; jobs are not reloaded after restart |
| JSON for job spec | Flexible schema + `Validate()` | Easy to extend vs. checks happen at runtime, not compile time |
| Aggregation input | Collect, then split across workers | Simple and correct vs. all transformed records held in memory |
| Percent complete | Based on records seen so far | Works for streaming sources with unknown size vs. not a true ETA until ingestion ends |

---

## Summary

The pipeline is designed around Go's core strengths: lightweight goroutines for parallelism, typed channels for safe data flow, and `context.Context` for clean cancellation. Each stage has a single responsibility, making the system easy to test in isolation and extend with new source types or export targets. The write-through store ensures observability data (progress, errors) is always queryable via the REST API, even while the pipeline is running.
