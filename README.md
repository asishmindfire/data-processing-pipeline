# Data Processing Pipeline

A concurrent data processing pipeline built in Go. Ingests data from CSV files, JSON files, and HTTP APIs; validates, transforms, and aggregates records; exports results to SQLite and files; and exposes a REST API for job management and observability.

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                    REST API Layer                    │
│   POST /pipelines   GET /pipelines   PATCH /cancel  │
└──────────────────────────┬──────────────────────────┘
                           │
              ┌────────────▼────────────┐
              │      Pipeline Engine    │
              │      (engine.go)        │
              └────────────┬────────────┘
                           │
   ┌───────────────────────▼──────────────────────────┐
   │                 Ingestion Stage                   │
   │   goroutine/source: CSV | JSON | API              │
   │   output: recordsCh                               │
   └───────────────────────┬──────────────────────────┘
                           │ recordsCh
   ┌───────────────────────▼──────────────────────────┐
   │               Validation Stage                    │
   │   N worker goroutines (fan-out)                   │
   │   valid → validatedCh   invalid → errorCh         │
   └───────────────────────┬──────────────────────────┘
                           │ validatedCh
   ┌───────────────────────▼──────────────────────────┐
   │             Transformation Stage                  │
   │   M worker goroutines (fan-out)                   │
   │   output: transformedCh                           │
   └───────────────────────┬──────────────────────────┘
                           │ transformedCh
   ┌───────────────────────▼──────────────────────────┐
   │               Aggregation Stage                   │
   │   Parallel partial agg → merge (fan-in)           │
   │   count, sum, avg, min, max, group-by             │
   │   output: resultCh                                │
   └───────────────────────┬──────────────────────────┘
                           │ resultCh
   ┌───────────────────────▼──────────────────────────┐
   │                 Export Stage                      │
   │   Write to SQLite DB + CSV file + JSON file       │
   └───────────────────────────────────────────────────┘

   Side Channels (run throughout):
   errorCh    ──► Error Collector  ──► ErrorStore (memory + SQLite)
   progressCh ──► Progress Tracker ──► Job.Metrics (atomic updates)
```

---

## Prerequisites

- **Go 1.22+** — [Download](https://golang.org/dl/)
- **GCC** (for SQLite CGO driver) — Install via [TDM-GCC](https://jmeubank.github.io/tdm-gcc/) on Windows
- **Git**

Verify your setup:
```bash
go version    # should print go1.22 or higher
gcc --version # should print gcc version
```

---

## Project Structure

```
data-processing-pipeline/
├── cmd/server/           # Entry point (main.go)
├── internal/
│   ├── api/              # REST handlers, router, middleware
│   ├── pipeline/         # 5 stages + engine + progress + errors
│   ├── models/           # Job, Record, Metrics structs
│   ├── store/            # Job and error storage (memory + SQLite)
│   └── config/           # Env var loader
├── migrations/           # SQL schema
├── testdata/             # Sample CSV and JSON files
├── tests/
│   ├── unit/             # Unit tests per stage
│   └── integration/      # Full pipeline end-to-end test
├── .env.example          # Environment variable template
└── go.mod
```

---

## Build & Run

**1. Clone and install dependencies**
```bash
git clone https://github.com/asishmindfire/data-processing-pipeline
cd data-processing-pipeline
go mod tidy
```

**2. Set up environment**
```bash
cp .env.example .env
# edit .env if needed — defaults work out of the box
```

**3. Run the server**
```bash
go run ./cmd/server
```

Server starts at `http://localhost:8080`

**4. Build binary**
```bash
go build -o bin/pipeline ./cmd/server
./bin/pipeline
```

---

## API Endpoints

### POST /api/v1/pipelines — Create a pipeline job

**Request:**
```bash
curl -X POST http://localhost:8080/api/v1/pipelines \
  -H "Content-Type: application/json" \
  -d '{
    "sources": [
      { "type": "csv",  "url": "https://people.sc.fsu.edu/~jburkardt/data/csv/hw_200.csv" },
      { "type": "json", "url": "https://jsonplaceholder.typicode.com/users" }
    ],
    "transformation_rules": {},
    "aggregation_fields": ["salary", "age"],
    "export_targets": [
      { "type": "db",   "path": "" },
      { "type": "csv",  "path": "./output/results.csv" },
      { "type": "json", "path": "./output/results.json" }
    ],
    "validation_workers": 5,
    "transform_workers": 5
  }'
```

**Response `201 Created`:**
```json
{
  "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "pending",
  "spec": { "..." : "..." },
  "metrics": null,
  "created_at": "2026-12-02T10:00:00Z",
  "updated_at": "2026-12-02T10:00:00Z"
}
```

---

### GET /api/v1/pipelines — List all jobs

```bash
curl http://localhost:8080/api/v1/pipelines
```

**Response `200 OK`:**
```json
[
  {
    "id": "a1b2c3d4-...",
    "status": "completed",
    "created_at": "2026-12-02T10:00:00Z"
  },
  {
    "id": "b2c3d4e5-...",
    "status": "running",
    "created_at": "2026-12-02T10:05:00Z"
  }
]
```

---

### GET /api/v1/pipelines/:id — Get job details

```bash
curl http://localhost:8080/api/v1/pipelines/a1b2c3d4-e5f6-7890-abcd-ef1234567890
```

**Response `200 OK`:**
```json
{
  "id": "a1b2c3d4-...",
  "status": "completed",
  "spec": {
    "sources": [{ "type": "csv", "url": "..." }],
    "validation_workers": 5,
    "transform_workers": 5
  },
  "start_time": "2026-12-02T10:00:00Z",
  "end_time": "2026-12-02T10:00:45Z"
}
```

---

### GET /api/v1/pipelines/:id/progress — Get live metrics

```bash
curl http://localhost:8080/api/v1/pipelines/a1b2c3d4-.../progress
```

**Response `200 OK`:**
```json
{
  "processed_count": 3200,
  "error_count": 12,
  "percent_complete": 71.1,
  "records_per_sec": 284.5,
  "start_time": "2026-12-02T10:00:00Z",
  "end_time": null,
  "stage_latencies": [
    { "stage": "ingestion",      "duration_ms": 1200000000 },
    { "stage": "validation",     "duration_ms": 2300000000 },
    { "stage": "transformation", "duration_ms": 1800000000 }
  ]
}
```

---

### GET /api/v1/pipelines/:id/results — Get aggregation results

```bash
curl http://localhost:8080/api/v1/pipelines/a1b2c3d4-.../results
```

**Response `200 OK`:**
```json
{
  "job_id": "a1b2c3d4-...",
  "message": "results saved to export targets configured in job spec"
}
```

---

### GET /api/v1/pipelines/:id/errors — Get failed records

```bash
curl http://localhost:8080/api/v1/pipelines/a1b2c3d4-.../errors
```

**Response `200 OK`:**
```json
[
  {
    "job_id": "a1b2c3d4-...",
    "stage": "validation",
    "message": "missing required field: name",
    "record": "map[age:25 id:96 salary:50000]",
    "timestamp": "2026-12-02T10:00:12Z"
  },
  {
    "job_id": "a1b2c3d4-...",
    "stage": "validation",
    "message": "field 'age' must be numeric, got: abc",
    "record": "map[age:abc id:97 name:Bad Record]",
    "timestamp": "2026-12-02T10:00:12Z"
  }
]
```

---

### PATCH /api/v1/pipelines/:id/cancel — Cancel a running job

```bash
curl -X PATCH http://localhost:8080/api/v1/pipelines/a1b2c3d4-.../cancel
```

**Response `200 OK`:**
```json
{
  "job_id": "a1b2c3d4-...",
  "message": "cancellation requested"
}
```

---

### DELETE /api/v1/pipelines/:id — Delete a job

```bash
curl -X DELETE http://localhost:8080/api/v1/pipelines/a1b2c3d4-...
```

**Response `204 No Content`**

---

## Running Tests

**Unit tests:**
```bash
go test ./tests/unit/... -v
```

**Integration tests:**
```bash
go test ./tests/integration/... -v
```

**All tests:**
```bash
go test ./... -v
```

**With coverage report:**
```bash
go test ./internal/pipeline/... -coverprofile=coverage.out
go tool cover -func=coverage.out
go tool cover -html=coverage.out   # opens visual report in browser
```

---

## Configuration

Copy `.env.example` to `.env` and adjust as needed:

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP server port |
| `DB_PATH` | `./pipeline.db` | SQLite database file path |
| `VALIDATION_WORKERS` | `5` | Validation stage worker pool size |
| `TRANSFORM_WORKERS` | `5` | Transformation stage worker pool size |
| `JOB_TIMEOUT_SECONDS` | `300` | Max job duration before timeout |

---

## Concurrency Model

| Stage | Goroutines | Channels |
|---|---|---|
| Ingestion | 1 per source (fan-out) | → `recordsCh` |
| Validation | N workers (configurable) | `recordsCh` → `validatedCh`, `errorCh` |
| Transformation | M workers (configurable) | `validatedCh` → `transformedCh` |
| Aggregation | Workers + merge (fan-in) | `transformedCh` → `resultCh` |
| Export | 1 writer | `resultCh` → DB/file |
| Error Collector | 1 | `errorCh` → ErrorStore |
| Progress Tracker | 1 | `progressCh` → Job.Metrics |

Cancellation propagates via `context.Context` — calling `PATCH /cancel` triggers `ctx.Done()` in every goroutine simultaneously.

---

## Design Decisions

| Decision | Choice | Reason |
|---|---|---|
| Database | SQLite | Zero config, single file, easy local dev |
| HTTP Router | `gorilla/mux` | Clean param routing (`/pipelines/:id`) |
| Worker pools | Configurable per job | Tunable throughput vs resource usage |
| Error handling | Non-blocking side channel | Errors never stall the pipeline |
| Aggregation | Parallel partial + merge | Correct results, scales with worker count |
| In-memory + DB | Write-through cache | Fast reads + durability across restarts |
