package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/api"
	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// Expected numbers for testdata/sample.csv + testdata/sample.json:
//
//	sample.csv : 100 rows, 5 invalid (rows 77, 96, 97, 98, 99)
//	sample.json:  50 rows, all valid
const (
	expectedIngested  = 150
	expectedErrors    = 5
	expectedProcessed = 145
)

func setupTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:") // in-memory DB for tests
	require.NoError(t, err)
	// one connection: with ":memory:" every new connection would be a
	// different, empty database
	db.SetMaxOpenConns(1)

	schema, err := os.ReadFile("../../migrations/001_init.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(schema))
	require.NoError(t, err)

	t.Cleanup(func() { db.Close() })
	return db
}

// serveFile serves a testdata file over HTTP, like `python -m http.server`.
func serveFile(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("../../testdata", name))
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(data)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// slowCSVServer streams rows forever until the client disconnects,
// so a job reading it never finishes on its own.
func slowCSVServer(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "id,name,age")
		for i := 0; ; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
			fmt.Fprintf(w, "%d,user%d,30\n", i, i)
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func newJob(id string, spec models.JobSpec) *models.Job {
	return &models.Job{
		ID: id, Spec: spec, Status: models.StatusPending,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
}

// runWithDeadline runs the engine and fails the test if it does not return
// in time (instead of hanging the whole test run like before).
func runWithDeadline(t *testing.T, e *pipeline.Engine, ctx context.Context, job *models.Job, d time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		e.Run(ctx, job)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("engine.Run did not return within %s (deadlock?)", d)
	}
}

func TestFullPipeline_CSVAndJSON(t *testing.T) {
	db := setupTestDB(t)
	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)

	outDir := t.TempDir()
	jsonOut := filepath.Join(outDir, "nested", "result.json") // folder does not exist yet
	csvOut := filepath.Join(outDir, "result.csv")

	job := newJob("test-job-1", models.JobSpec{
		Sources: []models.InputSource{
			{Type: "csv", URL: serveFile(t, "sample.csv")},
			{Type: "json", URL: serveFile(t, "sample.json")},
		},
		AggregationFields: []string{"age", "annual_income"},
		ExportTargets: []models.ExportTarget{
			{Type: "db"},
			{Type: "json", Path: jsonOut},
			{Type: "csv", Path: csvOut},
		},
		ValidationWorkers: 3,
		TransformWorkers:  3,
	})
	require.NoError(t, jobStore.Save(job))

	runWithDeadline(t, engine, context.Background(), job, 10*time.Second)

	got, err := jobStore.Get(job.ID)
	require.NoError(t, err)

	// status and timestamps
	assert.Equal(t, models.StatusCompleted, got.Status)
	require.NotNil(t, got.StartTime)
	require.NotNil(t, got.EndTime)

	// errors: exactly the 5 bad rows in sample.csv
	errs, err := errorStore.GetByJobID(job.ID)
	require.NoError(t, err)
	assert.Len(t, errs, expectedErrors)
	for _, e := range errs {
		assert.Equal(t, "validation", e.Stage)
	}

	// metrics
	require.NotNil(t, got.Metrics)
	m := got.Metrics
	assert.Equal(t, int64(expectedIngested), m.IngestedCount)
	assert.Equal(t, int64(expectedProcessed), m.ProcessedCount)
	assert.Equal(t, int64(expectedErrors), m.ErrorCount)
	assert.Equal(t, int64(0), m.PendingCount)
	assert.Equal(t, 100.0, m.PercentComplete)
	assert.NotNil(t, m.EndTime)

	stages := map[string]bool{}
	for _, l := range m.StageLatencies {
		stages[l.Stage] = true
	}
	for _, s := range []string{"ingestion", "validation", "transformation", "aggregation", "export"} {
		assert.True(t, stages[s], "missing latency for stage %s", s)
	}

	// aggregation result
	require.NotNil(t, got.Result)
	assert.Equal(t, int64(expectedProcessed), got.Result.Count)
	assert.Contains(t, got.Result.Avg, "age")
	assert.Contains(t, got.Result.Avg, "annual_income", "salary renamed by the default rule")
	assert.NotContains(t, got.Result.Sum, "id", "only aggregation_fields are aggregated")

	// exports: DB row and both files
	var count int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM job_results WHERE job_id = ?`, job.ID).Scan(&count))
	assert.Equal(t, 1, count, "expected one result row in job_results table")
	assert.FileExists(t, jsonOut)
	assert.FileExists(t, csvOut)
}

func TestFullPipeline_CancelBeforeStart(t *testing.T) {
	db := setupTestDB(t)
	jobStore := store.NewJobStore(db)
	engine := pipeline.NewEngine(jobStore, store.NewErrorStore(db), db)

	job := newJob("test-job-cancel", models.JobSpec{
		Sources:           []models.InputSource{{Type: "csv", URL: serveFile(t, "sample.csv")}},
		ValidationWorkers: 2,
		TransformWorkers:  2,
	})
	require.NoError(t, jobStore.Save(job))

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	runWithDeadline(t, engine, ctx, job, 5*time.Second)

	got, err := jobStore.Get(job.ID)
	require.NoError(t, err)
	assert.Equal(t, models.StatusCancelled, got.Status)
	assert.Nil(t, got.Result)
}

func TestFullPipeline_CancelWhileRunning(t *testing.T) {
	db := setupTestDB(t)
	jobStore := store.NewJobStore(db)
	engine := pipeline.NewEngine(jobStore, store.NewErrorStore(db), db)

	job := newJob("test-job-cancel-mid", models.JobSpec{
		Sources:           []models.InputSource{{Type: "csv", URL: slowCSVServer(t)}},
		ExportTargets:     []models.ExportTarget{{Type: "db"}},
		ValidationWorkers: 2,
		TransformWorkers:  2,
	})
	require.NoError(t, jobStore.Save(job))

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(300 * time.Millisecond) // let some records flow first
		cancel()
	}()

	runWithDeadline(t, engine, ctx, job, 5*time.Second)

	got, err := jobStore.Get(job.ID)
	require.NoError(t, err)
	assert.Equal(t, models.StatusCancelled, got.Status)
	assert.Greater(t, got.Metrics.IngestedCount, int64(0), "some records were read before cancelling")

	var count int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM job_results WHERE job_id = ?`, job.ID).Scan(&count))
	assert.Equal(t, 0, count, "a cancelled job must not export results")
}

func TestFullPipeline_Timeout(t *testing.T) {
	db := setupTestDB(t)
	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)

	job := newJob("test-job-timeout", models.JobSpec{
		Sources:           []models.InputSource{{Type: "csv", URL: slowCSVServer(t)}},
		TimeoutSeconds:    1,
		ValidationWorkers: 2,
		TransformWorkers:  2,
	})
	require.NoError(t, jobStore.Save(job))

	runWithDeadline(t, engine, context.Background(), job, 5*time.Second)

	got, err := jobStore.Get(job.ID)
	require.NoError(t, err)
	assert.Equal(t, models.StatusFailed, got.Status)

	errs, _ := errorStore.GetByJobID(job.ID)
	require.NotEmpty(t, errs)
	assert.Contains(t, errs[len(errs)-1].Message, "timed out")
}

func TestFullPipeline_BadSourceFailsJob(t *testing.T) {
	db := setupTestDB(t)
	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)

	missing := httptest.NewServer(http.NotFoundHandler())
	defer missing.Close()

	job := newJob("test-job-404", models.JobSpec{
		Sources:           []models.InputSource{{Type: "csv", URL: missing.URL}},
		ValidationWorkers: 1,
		TransformWorkers:  1,
	})
	require.NoError(t, jobStore.Save(job))

	runWithDeadline(t, engine, context.Background(), job, 5*time.Second)

	got, _ := jobStore.Get(job.ID)
	assert.Equal(t, models.StatusFailed, got.Status, "no source produced data")

	errs, _ := errorStore.GetByJobID(job.ID)
	require.Len(t, errs, 1)
	assert.Equal(t, "ingestion", errs[0].Stage)
	assert.Contains(t, errs[0].Message, "404")
}

// ---------------------------------------------------------------------
// HTTP API end to end: the same flow you follow in Swagger
// ---------------------------------------------------------------------

func newAPIServer(t *testing.T) *httptest.Server {
	t.Helper()
	db := setupTestDB(t)
	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)
	handler := api.NewHandler(jobStore, errorStore, engine, api.Defaults{ValidationWorkers: 3, TransformWorkers: 3})

	server := httptest.NewServer(api.NewRouter(handler))
	t.Cleanup(server.Close)
	return server
}

func doJSON(t *testing.T, method, url string, body interface{}, out interface{}) int {
	t.Helper()
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		require.NoError(t, err)
	}

	req, err := http.NewRequest(method, url, bytes.NewReader(payload))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	if out != nil && resp.StatusCode != http.StatusNoContent {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(out))
	}
	return resp.StatusCode
}

func TestAPI_FullFlow(t *testing.T) {
	server := newAPIServer(t)
	base := server.URL + "/api/v1/pipelines"

	// 1. invalid spec is rejected with 400 and a JSON error
	var apiErr api.ErrorResponse
	status := doJSON(t, http.MethodPost, base, models.JobSpec{}, &apiErr)
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, apiErr.Error, "at least one source")

	// 2. create a job
	spec := models.JobSpec{
		Sources: []models.InputSource{
			{Type: "csv", URL: serveFile(t, "sample.csv")},
			{Type: "json", URL: serveFile(t, "sample.json")},
		},
		GroupBy:       "age",
		ExportTargets: []models.ExportTarget{{Type: "db"}},
	}
	var created models.Job
	status = doJSON(t, http.MethodPost, base, spec, &created)
	require.Equal(t, http.StatusCreated, status)
	assert.Equal(t, models.StatusPending, created.Status)
	assert.Equal(t, 3, created.Spec.ValidationWorkers, "default worker count applied")
	jobURL := base + "/" + created.ID

	// 3. poll progress until the job finishes
	var progress api.ProgressResponse
	deadline := time.Now().Add(10 * time.Second)
	for {
		require.Equal(t, http.StatusOK, doJSON(t, http.MethodGet, jobURL+"/progress", nil, &progress))
		if progress.Status != models.StatusPending && progress.Status != models.StatusRunning {
			break
		}
		require.True(t, time.Now().Before(deadline), "job did not finish in time")
		time.Sleep(20 * time.Millisecond)
	}
	assert.Equal(t, models.StatusCompleted, progress.Status)
	assert.Equal(t, int64(expectedProcessed), progress.ProcessedCount)
	assert.Equal(t, int64(expectedErrors), progress.ErrorCount)
	assert.Equal(t, 100.0, progress.PercentComplete)
	assert.NotNil(t, progress.EndTime)

	// 4. results
	var results api.ResultsResponse
	require.Equal(t, http.StatusOK, doJSON(t, http.MethodGet, jobURL+"/results", nil, &results))
	require.NotNil(t, results.Result)
	assert.Equal(t, int64(expectedProcessed), results.Result.Count)
	assert.NotEmpty(t, results.Result.GroupBy, "group_by from the spec is applied")

	// 5. errors
	var errs []models.PipelineError
	require.Equal(t, http.StatusOK, doJSON(t, http.MethodGet, jobURL+"/errors", nil, &errs))
	assert.Len(t, errs, expectedErrors)

	// 6. list contains the job
	var jobs []models.Job
	require.Equal(t, http.StatusOK, doJSON(t, http.MethodGet, base, nil, &jobs))
	assert.Len(t, jobs, 1)

	// 7. cancelling a finished job is a conflict
	assert.Equal(t, http.StatusConflict, doJSON(t, http.MethodPatch, jobURL+"/cancel", nil, &apiErr))

	// 8. delete, then it is gone
	assert.Equal(t, http.StatusNoContent, doJSON(t, http.MethodDelete, jobURL, nil, nil))
	assert.Equal(t, http.StatusNotFound, doJSON(t, http.MethodGet, jobURL, nil, &apiErr))
}

func TestAPI_CancelRunningJob(t *testing.T) {
	server := newAPIServer(t)
	base := server.URL + "/api/v1/pipelines"

	var created models.Job
	require.Equal(t, http.StatusCreated, doJSON(t, http.MethodPost, base, models.JobSpec{
		Sources: []models.InputSource{{Type: "csv", URL: slowCSVServer(t)}},
	}, &created))
	jobURL := base + "/" + created.ID

	time.Sleep(200 * time.Millisecond)

	var msg api.MessageResponse
	require.Equal(t, http.StatusOK, doJSON(t, http.MethodPatch, jobURL+"/cancel", nil, &msg))
	assert.Equal(t, "cancellation requested", msg.Message)

	// status becomes "cancelled" shortly after
	var job models.Job
	deadline := time.Now().Add(5 * time.Second)
	for {
		doJSON(t, http.MethodGet, jobURL, nil, &job)
		if job.Status == models.StatusCancelled {
			break
		}
		require.True(t, time.Now().Before(deadline), "job stuck in status %s", job.Status)
		time.Sleep(20 * time.Millisecond)
	}

	// results are not available for a cancelled job
	var apiErr api.ErrorResponse
	assert.Equal(t, http.StatusConflict, doJSON(t, http.MethodGet, jobURL+"/results", nil, &apiErr))
}
