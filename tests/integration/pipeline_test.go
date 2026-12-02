package integration

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupTestDB(t *testing.T) *sql.DB {
	db, err := sql.Open("sqlite3", ":memory:") // in-memory DB for tests
	require.NoError(t, err)

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS jobs (
			id TEXT PRIMARY KEY, status TEXT, spec TEXT,
			created_at DATETIME, updated_at DATETIME
		);
		CREATE TABLE IF NOT EXISTS job_errors (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id TEXT, stage TEXT, message TEXT, record TEXT, timestamp DATETIME
		);
		CREATE TABLE IF NOT EXISTS job_results (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id TEXT, result TEXT, created_at DATETIME
		);
	`)
	require.NoError(t, err)
	return db
}

func TestFullPipeline_CSVAndJSON(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)

	// serve sample CSV via mock HTTP server
	csvData, err := os.ReadFile("../../testdata/sample.csv")
	require.NoError(t, err)
	csvServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(csvData)
	}))
	defer csvServer.Close()

	// serve sample JSON via mock HTTP server
	jsonData, err := os.ReadFile("../../testdata/sample.json")
	require.NoError(t, err)
	jsonServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(jsonData)
	}))
	defer jsonServer.Close()

	// build job spec
	job := &models.Job{
		ID: "test-job-1",
		Spec: models.JobSpec{
			Sources: []models.InputSource{
				{Type: "csv", URL: csvServer.URL},
				{Type: "json", URL: jsonServer.URL},
			},
			ExportTargets:     []models.ExportTarget{{Type: "db", Path: ""}},
			ValidationWorkers: 3,
			TransformWorkers:  3,
		},
		Status:    models.StatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	require.NoError(t, jobStore.Save(job))

	// run full pipeline
	ctx := context.Background()
	engine.Run(ctx, job)

	// allow time for async operations to complete
	time.Sleep(500 * time.Millisecond)

	// assert 1: job status is completed
	updatedJob, err := jobStore.Get("test-job-1")
	require.NoError(t, err)
	assert.Equal(t, models.StatusCompleted, updatedJob.Status)

	// assert 2: error count matches expected bad records (2 from CSV)
	errors, err := errorStore.GetByJobID("test-job-1")
	require.NoError(t, err)
	assert.Equal(t, 2, len(errors), "expected 2 validation errors from bad CSV rows")

	// assert 3: metrics exist
	assert.NotNil(t, updatedJob.Metrics)
	assert.Greater(t, updatedJob.Metrics.ProcessedCount, int64(0))

	// assert 4: result saved to DB
	var count int
	err = db.QueryRow(`SELECT COUNT(*) FROM job_results WHERE job_id = ?`, "test-job-1").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "expected one result row in job_results table")
}

func TestFullPipeline_Cancellation(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)

	csvServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("id,name,age\n1,John,25\n2,Jane,30\n"))
	}))
	defer csvServer.Close()

	job := &models.Job{
		ID: "test-job-cancel",
		Spec: models.JobSpec{
			Sources:           []models.InputSource{{Type: "csv", URL: csvServer.URL}},
			ValidationWorkers: 2,
			TransformWorkers:  2,
		},
		Status:    models.StatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	require.NoError(t, jobStore.Save(job))

	// cancel immediately
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	engine.Run(ctx, job)

	updatedJob, err := jobStore.Get("test-job-cancel")
	require.NoError(t, err)
	assert.Equal(t, models.StatusCancelled, updatedJob.Status)
}
