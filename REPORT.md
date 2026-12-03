# Design Report — Data Processing Pipeline

**Author:** Ashish Kumar Sharma
**Date:** 2026-12-03

---

## Design Choices

**Language & Framework**
Go was chosen for its first-class concurrency primitives (goroutines and channels), low memory overhead, and fast compile times. The standard `net/http` library handles the REST API — no framework needed — keeping external dependencies minimal.

**Database**
SQLite via `mattn/go-sqlite3` was selected for zero-config local development. All job metadata, errors, and results are persisted to a single `.db` file. Swapping to Postgres requires only a driver change and connection string update — the `database/sql` query layer is identical.

**Storage Layer**
A write-through cache pattern is used: every write goes to both an in-memory map (for O(1) reads) and SQLite (for durability across restarts). `sync.RWMutex` allows multiple concurrent readers with exclusive writers.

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
- **Progress Tracker** — drains `progressCh` and updates `Job.Metrics` atomically

**Fan-out** in validation and transformation: N goroutines all read from the same input channel. Go's channel scheduler distributes work automatically — whichever worker is free picks the next record.

**Fan-in** in aggregation: records are partitioned across worker goroutines for parallel partial aggregation, then a single merge step combines them. Averages are computed from merged totals (not averaged averages) to ensure correctness across unequal chunk sizes.

**Cancellation** propagates via `context.Context`. The `PATCH /cancel` endpoint calls the job's `context.CancelFunc`, which triggers `ctx.Done()` simultaneously in every goroutine. All stage loops check `ctx.Done()` on every iteration.

---

## Trade-offs

| Decision | Choice | Trade-off |
|---|---|---|
| Database | SQLite | Zero config vs. no concurrent writes at scale |
| Worker pool size | Configurable per job spec | Flexible tuning vs. risk of over-provisioning memory |
| Error handling | Non-blocking side channel | Errors never stall the pipeline vs. slight delay in persistence |
| Aggregation | Two-phase parallel + merge | Correct at scale vs. more complex than single-goroutine fan-in |
| In-memory + DB store | Write-through cache | Fast reads + durability vs. memory grows with job count |
| JSON for job spec | Flexible schema | Easy to extend vs. no compile-time validation of user input |

---

## Summary

The pipeline is designed around Go's core strengths: lightweight goroutines for parallelism, typed channels for safe data flow, and `context.Context` for clean cancellation. Each stage has a single responsibility, making the system easy to test in isolation and extend with new source types or export targets. The write-through store ensures observability data (progress, errors) is always queryable via the REST API, even while the pipeline is running.
