# Golang Data Processing Pipeline — Implementation Plan

**Project:** Golang Assignment — Data Processing Pipeline  
**Prepared by:** Ashish Kumar Sharma  
**Date:** 2026-11-20  

---

## 1. Overview

This document outlines the step-by-step implementation plan for a concurrent data processing pipeline in Go. The pipeline ingests data from CSV files, JSON files, and HTTP APIs; validates, transforms, and aggregates records; exports results to a database and/or files; and exposes a REST API for job management and observability.

---

## 2. Architecture Summary

```
┌──────────────────────────────────────────────────┐
│                   REST API Layer                  │
│  (Job Management + Progress + Errors + Results)   │
└─────────────────────┬────────────────────────────┘
                      │
         ┌────────────▼────────────┐
         │      Pipeline Engine    │
         └────────────┬────────────┘
                      │
  ┌───────────────────▼─────────────────────────┐
  │             Ingestion Stage                  │
  │  Goroutine per source: CSV / JSON / API      │
  │  Output: recordsCh                           │
  └───────────────────┬─────────────────────────┘
                      │
  ┌───────────────────▼─────────────────────────┐
  │            Validation Stage                  │
  │  Worker pool (fan-out) → validatedCh         │
  │  Invalid records → errorCh                   │
  └───────────────────┬─────────────────────────┘
                      │
  ┌───────────────────▼─────────────────────────┐
  │           Transformation Stage               │
  │  Worker pool (fan-out) → transformedCh       │
  └───────────────────┬─────────────────────────┘
                      │
  ┌───────────────────▼─────────────────────────┐
  │            Aggregation Stage                 │
  │  Fan-in goroutine → partialAggCh → finalAgg  │
  └───────────────────┬─────────────────────────┘
                      │
  ┌───────────────────▼─────────────────────────┐
  │              Export Stage                    │
  │  Write to DB (SQLite/Postgres) + CSV/JSON    │
  └─────────────────────────────────────────────┘

Side channels:
  errorCh     → Error Collector goroutine
  progressCh  → Progress Tracker goroutine
```

---

## 3. Project Structure

```
data-processing-pipeline/
├── cmd/
│   └── server/
│       └── main.go               # Entry point
├── internal/
│   ├── api/
│   │   ├── handler.go            # REST handlers
│   │   ├── router.go             # Route definitions
│   │   └── middleware.go         # Logging, recovery
│   ├── pipeline/
│   │   ├── engine.go             # Pipeline orchestrator
│   │   ├── ingestion.go          # CSV / JSON / API readers
│   │   ├── validation.go         # Schema + business rule validators
│   │   ├── transformation.go     # Type conversion, normalization
│   │   ├── aggregation.go        # Count, sum, avg, group-by
│   │   ├── export.go             # DB writer + file writer
│   │   ├── progress.go           # Progress tracker goroutine
│   │   └── errors.go             # Error collector goroutine
│   ├── models/
│   │   ├── job.go                # Job spec, status, metadata
│   │   ├── record.go             # Typed record struct
│   │   └── metrics.go            # Metrics struct
│   ├── store/
│   │   ├── job_store.go          # In-memory + DB job registry
│   │   └── error_store.go        # Error log storage
│   └── config/
│       └── config.go             # Env var + JSON config loader
├── migrations/
│   └── 001_init.sql              # DB schema
├── testdata/
│   ├── sample.csv
│   └── sample.json
├── tests/
│   ├── unit/
│   │   ├── validation_test.go
│   │   ├── transformation_test.go
│   │   └── ingestion_test.go
│   └── integration/
│       └── pipeline_test.go
├── go.mod
├── go.sum
├── README.md
└── IMPLEMENTATION_PLAN.md
```

---

## 4. Technology Stack

| Component         | Choice                      | Reason                                      |
|-------------------|-----------------------------|---------------------------------------------|
| Language          | Go 1.22+                    | Required by assignment                      |
| HTTP Framework    | `net/http` (stdlib)         | Lightweight, no external dependency         |
| Database          | SQLite (`mattn/go-sqlite3`) | Zero-config, easy local dev                 |
| CSV Parsing       | `encoding/csv` (stdlib)     | Built-in, no overhead                       |
| JSON Parsing      | `encoding/json` (stdlib)    | Built-in                                    |
| Router            | `gorilla/mux` or `chi`      | Clean param routing (`/pipelines/:id`)      |
| Metrics           | Prometheus-compatible format| Optional; exposed via `/metrics`            |
| Testing           | `testing` + `testify`       | Standard Go test tooling                    |

---

## 5. Implementation Steps

### Phase 1 — Project Setup (Day 1)

- [ ] Initialize Go module: `go mod init github.com/<user>/data-processing-pipeline`
- [ ] Set up folder structure as outlined in Section 3
- [ ] Add dependencies: `go get github.com/gorilla/mux`, `go get github.com/mattn/go-sqlite3`, `go get github.com/stretchr/testify`
- [ ] Create `config/config.go` to load env vars and default config
- [ ] Set up `migrations/001_init.sql` with tables:
  - `jobs` (id, status, spec JSON, created_at, updated_at)
  - `job_errors` (id, job_id, stage, message, record JSON, timestamp)
  - `job_results` (id, job_id, result JSON, created_at)

---

### Phase 2 — Core Models & Store (Day 1–2)

- [ ] Define `models/record.go`:
  - Generic `Record` struct with source type, raw data map, and parsed fields
- [ ] Define `models/job.go`:
  - `JobSpec` (input sources, transformation rules, aggregation config, export targets, concurrency options)
  - `JobStatus` (pending / running / completed / cancelled / failed)
  - `Job` (ID, spec, status, progress, start/end time)
- [ ] Define `models/metrics.go`:
  - `Metrics` (processed count, error count, rate records/sec, stage latencies)
- [ ] Implement `store/job_store.go`:
  - In-memory map with mutex for fast access
  - SQLite persistence for durability across restarts
- [ ] Implement `store/error_store.go`:
  - Append-only error log per job, queryable by job ID

---

### Phase 3 — Ingestion Stage (Day 2–3)

- [ ] Implement `pipeline/ingestion.go`:

  **CSV Reader:**
  ```go
  func ReadCSV(ctx context.Context, url string, out chan<- Record) error
  // Uses http.Get or os.Open, streams rows via csv.NewReader
  ```

  **JSON Reader:**
  ```go
  func ReadJSON(ctx context.Context, url string, out chan<- Record) error
  // Uses http.Get, streams array elements via json.Decoder
  ```

  **HTTP API Reader:**
  ```go
  func ReadAPI(ctx context.Context, endpoint string, out chan<- Record) error
  // Calls external REST API, decodes JSON response
  ```

- [ ] Fan-out: launch one goroutine per source, all writing to shared `recordsCh`
- [ ] Use `sync.WaitGroup` to close `recordsCh` when all sources complete
- [ ] Honor `ctx.Done()` for cancellation in every reader loop

---

### Phase 4 — Validation Stage (Day 3)

- [ ] Implement `pipeline/validation.go`:
  - Worker pool: N goroutines read from `recordsCh`, write valid records to `validatedCh`, send errors to `errorCh`
  - Rules to validate:
    - Required fields present
    - Type checks (numeric fields, date formats)
    - Range checks (e.g., percentage between 0–100)
    - Custom business rules per job spec
  - Invalid records are sent to `errorCh` with stage label `"validation"` and NOT forwarded
- [ ] Pool size is configurable per job spec (`validationWorkers int`)

---

### Phase 5 — Transformation Stage (Day 3–4)

- [ ] Implement `pipeline/transformation.go`:
  - Worker pool: M goroutines read from `validatedCh`, write to `transformedCh`
  - Transformations to apply:
    - Type conversions (string → float64, string → time.Time)
    - Field normalization (trim whitespace, lowercase, unit conversion)
    - Field enrichment (derived fields, computed columns)
    - Mapping/renaming fields per job spec config
- [ ] Pool size configurable (`transformWorkers int`)

---

### Phase 6 — Aggregation Stage (Day 4)

- [ ] Implement `pipeline/aggregation.go`:
  - Single fan-in goroutine reads all transformed records
  - Computes: `count`, `sum`, `avg`, `min`, `max`, `group-by` aggregations
  - For parallel aggregation: partition records across worker goroutines writing to `partialAggCh`, then a merge goroutine produces `finalAggCh`
  - Final aggregation result is stored in job metadata

---

### Phase 7 — Export Stage (Day 4–5)

- [ ] Implement `pipeline/export.go`:
  - Goroutine reads from `transformedCh` / `finalAggCh`
  - **DB export:** `INSERT` records into SQLite `job_results` table using `database/sql`
  - **File export:** write CSV via `encoding/csv`, write JSON via `encoding/json`
  - Export targets are configurable per job spec (db, csv, json, or multiple)

---

### Phase 8 — Progress Tracking & Error Collection (Day 5)

- [ ] Implement `pipeline/progress.go`:
  - Goroutine listens on `progressCh`
  - Atomically updates `Job.Metrics`: processed count, error count, percent complete
  - Records stage start/end times for latency tracking
  - Calculates `records/sec` rate using elapsed time

- [ ] Implement `pipeline/errors.go`:
  - Goroutine listens on `errorCh`
  - Appends error records to `store/error_store.go`
  - Stores: stage name, error message, raw record, timestamp

---

### Phase 9 — Pipeline Engine (Day 5–6)

- [ ] Implement `pipeline/engine.go`:
  - `Run(ctx context.Context, job *Job)` — wires all stages together
  - Creates all channels with configurable buffer sizes
  - Launches goroutines in order: ingestion → validation → transform → aggregation → export + side channels
  - Monitors `ctx.Done()` and broadcasts cancellation
  - Updates job status to `running`, then `completed` / `cancelled` / `failed`
  - Uses `errgroup` or `sync.WaitGroup` for clean goroutine lifecycle management

---

### Phase 10 — REST API (Day 6–7)

- [ ] Implement `api/router.go` — register all endpoints
- [ ] Implement `api/handler.go`:

  | Endpoint | Handler Logic |
  |---|---|
  | `POST /api/v1/pipelines` | Parse job spec JSON → create job → start pipeline goroutine → return job ID |
  | `GET /api/v1/pipelines` | Return all jobs from job store with status summary |
  | `GET /api/v1/pipelines/:id` | Return full job details including spec and status |
  | `GET /api/v1/pipelines/:id/progress` | Return metrics: processed, errors, %, rate, start/end time |
  | `GET /api/v1/pipelines/:id/results` | Return aggregation results or file export link |
  | `GET /api/v1/pipelines/:id/errors` | Return paginated list of failed records with error messages |
  | `PATCH /api/v1/pipelines/:id/cancel` | Call `cancel()` on job's context, set status to cancelling |
  | `DELETE /api/v1/pipelines/:id` | Remove job and all associated artifacts from store + DB |

- [ ] Add middleware: request logging, panic recovery, JSON content-type headers

---

### Phase 11 — Testing (Day 7–8)

- [ ] **Unit Tests** (`tests/unit/`):
  - `validation_test.go`: test required field checks, type validation, range checks with valid and invalid inputs
  - `transformation_test.go`: test type conversions, normalization rules, enrichment
  - `ingestion_test.go`: mock HTTP server to test CSV/JSON/API readers

- [ ] **Integration Tests** (`tests/integration/`):
  - `pipeline_test.go`: run full pipeline on `testdata/sample.csv` + `testdata/sample.json`
  - Assert: correct record counts, expected aggregation values, error counts, final job status

- [ ] Use `httptest.NewServer` to mock external APIs in tests
- [ ] Target: >80% coverage on `internal/pipeline/` package

---

### Phase 12 — Sample Data & README (Day 8)

- [ ] Create `testdata/sample.csv` — 100 rows of synthetic data (name, age, salary, date)
- [ ] Create `testdata/sample.json` — 50 records matching JSON API format
- [ ] Write `README.md` with:
  - Architecture diagram (ASCII)
  - Prerequisites (Go 1.22+, SQLite)
  - Build & run instructions
  - Example `POST /api/v1/pipelines` request body
  - Example API responses for all endpoints
  - How to run tests

---

## 6. Concurrency Model Summary

| Stage | Goroutines | Channels Used |
|---|---|---|
| Ingestion | 1 per source (fan-out) | `recordsCh` |
| Validation | N workers (configurable) | `recordsCh` → `validatedCh`, `errorCh` |
| Transformation | M workers (configurable) | `validatedCh` → `transformedCh` |
| Aggregation | 1 fan-in (+ optional partial workers) | `transformedCh` → `resultCh` |
| Export | 1 writer | `resultCh` |
| Progress Tracker | 1 | `progressCh` |
| Error Collector | 1 | `errorCh` |

**Cancellation:** Every goroutine checks `ctx.Done()`. The PATCH cancel endpoint calls the job's `context.CancelFunc`, which propagates through all stages cleanly.

---

## 7. Key Design Decisions & Trade-offs

| Decision | Choice | Trade-off |
|---|---|---|
| DB for job metadata | SQLite | Simple setup; Postgres for production scale |
| Worker pool size | Configurable per job spec | Tunable for throughput vs. resource usage |
| Error handling | Non-blocking side channel | Errors never stall the pipeline |
| Aggregation | Single goroutine fan-in | Simpler correctness; parallel partial agg for scale |
| API framework | `gorilla/mux` | Minimal external dependency over raw `net/http` |
| In-memory vs. persistent store | Both (write-through) | Fast reads + durability |

---

## 8. Timeline (8 Working Days)

| Day | Phase | Deliverable |
|---|---|---|
| 1 | Phase 1–2 | Project setup, models, store |
| 2–3 | Phase 3–4 | Ingestion + Validation stages |
| 3–4 | Phase 5–6 | Transformation + Aggregation stages |
| 4–5 | Phase 7–8 | Export + Progress + Error collection |
| 5–6 | Phase 9 | Pipeline engine wiring |
| 6–7 | Phase 10 | REST API complete |
| 7–8 | Phase 11 | Tests (unit + integration) |
| 8 | Phase 12 | Sample data, README, final review |

---

## 9. External Data Sources Used

| Type | Source | URL |
|---|---|---|
| CSV | Height/Weight dataset | `https://people.sc.fsu.edu/~jburkardt/data/csv/hw_200.csv` |
| JSON API | JSONPlaceholder posts | `https://jsonplaceholder.typicode.com/posts` |
| REST API | Open-Meteo weather | `https://api.open-meteo.com/v1/forecast?latitude=20&longitude=85&current_weather=true` |

---

## 10. Acceptance Checklist

- [ ] Pipeline runs end-to-end on sample CSV + JSON + API sources
- [ ] Cancellation via `PATCH /cancel` stops all workers gracefully
- [ ] Progress and metrics queryable via `/progress` endpoint
- [ ] Errors and failed records queryable via `/errors` endpoint
- [ ] Unit tests: validators, transformers, parsers
- [ ] Integration test: full pipeline run with assertions on output
- [ ] README with build/run/test instructions and example API calls

---

*End of Implementation Plan*
