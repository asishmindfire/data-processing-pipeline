# Data Processing Pipeline

A concurrent data processing pipeline built in Go. It ingests data from CSV files, JSON files and HTTP APIs; validates, transforms and aggregates the records; exports results to SQLite and files; and exposes a REST API for job management and observability.

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                    REST API Layer                   │
│   POST /pipelines   GET /pipelines   PATCH /cancel  │
└──────────────────────────┬──────────────────────────┘
                           │  go engine.Run(ctx, job)   (returns 201 immediately)
              ┌────────────▼────────────┐
              │      Pipeline Engine    │
              │      (engine.go)        │
              └────────────┬────────────┘
                           │
   ┌───────────────────────▼──────────────────────────┐
   │                 Ingestion Stage                  │
   │   1 goroutine per source: CSV | JSON | API       │
   │   output: recordsCh                              │
   └───────────────────────┬──────────────────────────┘
                           │ recordsCh
   ┌───────────────────────▼──────────────────────────┐
   │               Validation Stage                   │
   │   N worker goroutines (fan-out)                  │
   │   valid → validatedCh   invalid → errorCh        │
   └───────────────────────┬──────────────────────────┘
                           │ validatedCh
   ┌───────────────────────▼──────────────────────────┐
   │             Transformation Stage                 │
   │   M worker goroutines (fan-out)                  │
   │   output: transformedCh                          │
   └───────────────────────┬──────────────────────────┘
                           │ transformedCh
   ┌───────────────────────▼──────────────────────────┐
   │               Aggregation Stage                  │
   │   parallel partial aggregation → merge (fan-in)  │
   │   count, sum, avg, min, max, group-by            │
   │   output: resultCh                               │
   └───────────────────────┬──────────────────────────┘
                           │ resultCh
   ┌───────────────────────▼──────────────────────────┐
   │                 Export Stage                     │
   │   SQLite (job_results) + CSV file + JSON file    │
   └──────────────────────────────────────────────────┘

   Side channels (run for the whole job):
   errorCh    ──► Error Collector  ──► ErrorStore (memory + SQLite)
   progressCh ──► Progress Tracker ──► JobStore.SetMetrics (snapshots)
```

---

## Prerequisites

- **Go 1.22+** — [Download](https://golang.org/dl/)

No C compiler is needed: SQLite uses the pure-Go driver `modernc.org/sqlite`.

---

## Project Structure

```
data-processing-pipeline/
├── cmd/server/           # Entry point (main.go)
├── docs/                 # Generated Swagger/OpenAPI files (swag init)
├── internal/
│   ├── api/              # REST handlers, router, middleware
│   ├── pipeline/         # 5 stages + engine + progress + error collector
│   ├── models/           # Job, JobSpec, Record, Metrics, AggregationResult
│   ├── store/            # Job and error storage (memory + SQLite)
│   └── config/           # Env var loader
├── migrations/           # SQL schema (applied automatically at startup)
├── testdata/             # Sample CSV and JSON input files
├── tests/
│   ├── unit/             # Unit tests per stage
│   └── integration/      # End-to-end pipeline + HTTP API tests
├── .env.example          # Environment variable template
└── go.mod
```

---

## Build & Run

```bash
git clone https://github.com/asishmindfire/data-processing-pipeline
cd data-processing-pipeline
go mod download
cp .env.example .env        # optional, defaults work out of the box
go run ./cmd/server
```

The server starts at `http://localhost:8080`:

| URL | What |
|---|---|
| `http://localhost:8080/swagger/index.html` | Swagger UI (try every endpoint in the browser) |
| `http://localhost:8080/api/v1/pipelines` | REST API |
| `http://localhost:8080/testdata/sample.csv` | Sample input files, served by the app itself |

Because sources are read over HTTP, the bundled sample files are served at `/testdata/...`, so you can use them as source URLs without running a separate file server.

Build a binary:
```bash
go build -o bin/pipeline ./cmd/server
./bin/pipeline
```

Regenerate Swagger docs after changing handler annotations:
```bash
go install github.com/swaggo/swag/cmd/swag@latest
swag init -g cmd/server/main.go
```

---

## Job Specification (request body of `POST /api/v1/pipelines`)

| Field | Type | Required | Description |
|---|---|---|---|
| `sources` | array of `{type, url}` | yes | `type` is `csv`, `json` or `api`. Each source is read by its own goroutine. |
| `export_targets` | array of `{type, path}` | no | `type` is `db`, `csv` or `json`. `path` is required for `csv`/`json`; missing folders are created. |
| `transformation_rules` | object `{"old": "new"}` | no | Field renames, applied after keys are lowercased. Default: `{"salary": "annual_income"}`. |
| `aggregation_fields` | array of strings | no | Numeric fields to aggregate. Default: every numeric field. |
| `group_by` | string | no | Field whose values are counted in `result.group_by`. |
| `validation_workers` | int | no | Validation worker pool size. Default: `VALIDATION_WORKERS` (5). |
| `transform_workers` | int | no | Transformation/aggregation worker pool size. Default: `TRANSFORM_WORKERS` (5). |
| `timeout_seconds` | int | no | Job is stopped and marked `failed` after this. Default: `JOB_TIMEOUT_SECONDS` (300). |

Invalid specs (no sources, unknown types, missing paths, negative numbers) are rejected with `400` before a job is created.

### Processing rules

**Validation** (records that fail go to `/errors` and are not processed further):

| Record shape | Rules |
|---|---|
| Has any of `name`, `age`, `salary`, `date` (people data) | `id` and `name` required and non-empty; `age` integer 0–150; `salary` numeric; `date` is `YYYY-MM-DD` |
| Has `Index` + `Height(Inches)` (hw_200.csv) | `Index`, `Height(Inches)`, `Weight(Pounds)` numeric |
| Anything else (e.g. API responses) | must not be empty |

**Transformation**: trim values, lowercase keys, convert numbers to `float64` and `YYYY-MM-DD` to dates, add `name_upper`, apply the rename rules.

**Ingestion details**: CSV headers are cleaned of stray quotes and spaces; nested JSON objects are flattened to dotted keys (`current_weather.temperature`); non-2xx HTTP responses are reported as errors.

---

## API Endpoints

The examples below are real responses from the bundled `testdata` files.

### POST /api/v1/pipelines — Create a pipeline job

```bash
curl -X POST http://localhost:8080/api/v1/pipelines \
  -H "Content-Type: application/json" \
  -d '{
    "sources": [
      { "type": "csv",  "url": "http://localhost:8080/testdata/sample.csv" },
      { "type": "json", "url": "http://localhost:8080/testdata/sample.json" }
    ],
    "aggregation_fields": ["age", "annual_income"],
    "export_targets": [
      { "type": "db",   "path": "" },
      { "type": "csv",  "path": "./output/results.csv" },
      { "type": "json", "path": "./output/results.json" }
    ],
    "validation_workers": 3,
    "transform_workers": 3
  }'
```

**Response `201 Created`** (the job runs in the background):
```json
{
  "id": "8c6b30dc-ddad-4d4f-99f8-ba1ea2490e56",
  "spec": {
    "sources": [ ... ],
    "transformation_rules": null,
    "aggregation_fields": ["age", "annual_income"],
    "group_by": "",
    "export_targets": [ ... ],
    "validation_workers": 3,
    "transform_workers": 3,
    "timeout_seconds": 0
  },
  "status": "pending",
  "metrics": null,
  "start_time": null,
  "end_time": null,
  "created_at": "2026-12-08T22:15:48.624+05:30",
  "updated_at": "2026-12-08T22:15:48.624+05:30"
}
```

**Response `400 Bad Request`:**
```json
{ "error": "sources[0].type \"xml\" is invalid: use csv, json or api" }
```

---

### GET /api/v1/pipelines — List all jobs (newest first)

```bash
curl http://localhost:8080/api/v1/pipelines
```
Returns an array of job objects (same shape as below).

---

### GET /api/v1/pipelines/:id — Get job details

Returns the full job: `spec`, `status`, `metrics`, `result`, `start_time`, `end_time`. `status` is one of `pending`, `running`, `completed`, `cancelled`, `failed`.

---

### GET /api/v1/pipelines/:id/progress — Get live metrics

```bash
curl http://localhost:8080/api/v1/pipelines/<id>/progress
```

**Response `200 OK`:**
```json
{
  "job_id": "8c6b30dc-ddad-4d4f-99f8-ba1ea2490e56",
  "status": "completed",
  "ingested_count": 150,
  "processed_count": 145,
  "error_count": 5,
  "pending_count": 0,
  "percent_complete": 100,
  "records_per_sec": 2134.35,
  "stage_latencies": [
    { "stage": "ingestion",      "start_time": "...", "end_time": "...", "duration_ms": 44 },
    { "stage": "validation",     "start_time": "...", "end_time": "...", "duration_ms": 44 },
    { "stage": "transformation", "start_time": "...", "end_time": "...", "duration_ms": 44 },
    { "stage": "aggregation",    "start_time": "...", "end_time": "...", "duration_ms": 44 },
    { "stage": "export",         "start_time": "...", "end_time": "...", "duration_ms": 16 }
  ],
  "start_time": "2026-12-08T22:15:48.645+05:30",
  "end_time": "2026-12-08T22:15:48.748+05:30"
}
```

- `pending_count = ingested - processed - errors`.
- While sources are still streaming the total is unknown, so `percent_complete` is the share of records seen so far that have left the pipeline; it is 100 once the job completes.
- The first four stages run **at the same time** (records stream through them), so each one ends when the input runs out and their durations are similar. Export starts only after aggregation has the final result.

---

### GET /api/v1/pipelines/:id/results — Get aggregation results

**Response `200 OK`:**
```json
{
  "job_id": "8c6b30dc-ddad-4d4f-99f8-ba1ea2490e56",
  "status": "completed",
  "result": {
    "count": 145,
    "sum": { "age": 5062, "annual_income": 9788000 },
    "avg": { "age": 34.91034482758621, "annual_income": 67503.44827586207 },
    "min": { "age": 22, "annual_income": 36000 },
    "max": { "age": 56, "annual_income": 120000 },
    "group_by": {}
  },
  "export_targets": [ { "type": "db", "path": "" } ]
}
```

**Response `409 Conflict`** while the job is not completed:
```json
{ "error": "job is running, results are available once it is completed" }
```

---

### GET /api/v1/pipelines/:id/errors — Get failed records

**Response `200 OK`** (the 5 invalid rows in `sample.csv`):
```json
[
  { "job_id": "...", "stage": "validation", "message": "field 'age' out of range (0-150): 900",
    "record": "map[age:900 date:2024-02-22 id:77 name:Yoda Master salary:0]", "timestamp": "..." },
  { "job_id": "...", "stage": "validation", "message": "missing required field: name",
    "record": "map[age:25 date:2024-05-28 id:96 name: salary:50000]", "timestamp": "..." },
  { "job_id": "...", "stage": "validation", "message": "field 'age' must be numeric, got: abc", ... },
  { "job_id": "...", "stage": "validation", "message": "field 'age' out of range (0-150): -10", ... },
  { "job_id": "...", "stage": "validation", "message": "field 'date' invalid format, expected YYYY-MM-DD: 15-06-2024", ... }
]
```
Stage-level problems (unreachable source, failed export, timeout) appear here too, with `stage` set to `ingestion`, `export` or `engine`.

---

### PATCH /api/v1/pipelines/:id/cancel — Cancel a running job

**Response `200 OK`:**
```json
{ "job_id": "...", "message": "cancellation requested" }
```
All goroutines stop and the status becomes `cancelled` (nothing is exported). Cancelling a job that already finished returns `409 Conflict`.

---

### DELETE /api/v1/pipelines/:id — Delete a job

**Response `204 No Content`.** Cancels the job if it is running, and removes it plus its errors and stored results from memory and SQLite. Exported files stay on disk.

---

## More example jobs

**hw_200.csv** (height/weight of 200 people), with renaming rules:
```json
{
  "sources": [ { "type": "csv", "url": "https://people.sc.fsu.edu/~jburkardt/data/csv/hw_200.csv" } ],
  "transformation_rules": { "Height(Inches)": "height_in", "Weight(Pounds)": "weight_lb" },
  "export_targets": [ { "type": "json", "path": "./output/hw.json" } ]
}
```
Result: 200 processed, 0 errors, `avg.height_in = 67.95`, `avg.weight_lb = 127.22`.

**External API** with group-by:
```json
{
  "sources": [ { "type": "api", "url": "https://jsonplaceholder.typicode.com/posts" } ],
  "aggregation_fields": ["id"],
  "group_by": "userid",
  "export_targets": [ { "type": "db", "path": "" } ]
}
```
Result: 100 posts, `group_by = {"1": 10, "2": 10, ... "10": 10}`.

---

## Running Tests

```bash
go test ./tests/unit/... -v          # unit tests: ingestion, validation, transformation, aggregation, spec validation
go test ./tests/integration/... -v   # end-to-end: full pipeline, cancellation, timeout, HTTP API flow
go test ./... -v                     # everything
```

Integration tests serve the `testdata` files from an in-process HTTP server and use an in-memory SQLite database, so they need no network access.

Coverage:
```bash
go test ./tests/... -coverpkg=./internal/... -coverprofile=coverage.out
go tool cover -func=coverage.out
```

---

## Configuration

Copy `.env.example` to `.env` and adjust as needed:

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP server port |
| `DB_PATH` | `./pipeline.db` | SQLite database file path |
| `VALIDATION_WORKERS` | `5` | Default validation worker pool size |
| `TRANSFORM_WORKERS` | `5` | Default transformation/aggregation worker pool size |
| `JOB_TIMEOUT_SECONDS` | `300` | Default max job duration (`0` = no timeout) |

---

## Concurrency Model

| Stage | Goroutines | Channels |
|---|---|---|
| Ingestion | 1 per source (fan-out) | → `recordsCh` |
| Validation | N workers | `recordsCh` → `validatedCh`, `errorCh`, `progressCh` |
| Transformation | M workers | `validatedCh` → `transformedCh`, `progressCh` |
| Aggregation | M workers + merge (fan-in) | `transformedCh` → `resultCh` |
| Export | 1 | `resultCh` → DB / files |
| Error Collector | 1 | `errorCh` → ErrorStore |
| Progress Tracker | 1 | `progressCh` → JobStore metrics snapshot |

**Shutdown and cancellation.** Every stage closes its output channel when it returns, so the next stage always finishes too. Every channel send also selects on `ctx.Done()`, so no goroutine can block forever after a cancel. The engine waits for all stages (`sync.WaitGroup`) before closing `errorCh` and `progressCh`, then waits for the collector and tracker to drain. `PATCH /cancel` and timeouts both work by cancelling the job's `context.Context`.

**Shared state.** The job store never hands out its internal pointers: reads return copies and writes go through `Update(id, func)` under a mutex. Metrics are owned by the tracker goroutine and published as immutable snapshots, so API reads never race with pipeline writes.

---

## Design Decisions

| Decision | Choice | Reason |
|---|---|---|
| Database | SQLite (`modernc.org/sqlite`, pure Go) | Zero config, single file, no C compiler needed |
| HTTP router | `gorilla/mux` | Clean path params (`/pipelines/{id}`) |
| API docs | Swagger via `swaggo/swag` | Interactive testing in the browser |
| Worker pools | Configurable per job | Tunable throughput vs resource usage |
| Error handling | Side channel + error store | Bad records never stall the pipeline |
| Aggregation | Parallel partial + merge | Correct results, scales with worker count |
| Job store | In-memory + SQLite write-through | Fast reads + durability of job metadata |

## Known Limitations

- Aggregation holds all transformed records in memory before splitting them across workers; very large inputs (e.g. multi-GB CSVs) would need streaming aggregation.
- Jobs are kept in memory; after a restart, past jobs are still in SQLite but are not reloaded into the API.
- JSON sources are decoded fully before records are emitted (CSV is streamed row by row).
