package pipeline

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
)

// Engine is the pipeline orchestrator. It wires all five stages together,
// creates channels, launches goroutines, and manages the job lifecycle
// from pending → running → completed/cancelled/failed.
type Engine struct {
	jobStore   *store.JobStore
	errorStore *store.ErrorStore
	db         *sql.DB
}

// NewEngine creates an Engine with the given job store, error store, and database.
func NewEngine(jobStore *store.JobStore, errorStore *store.ErrorStore, db *sql.DB) *Engine {
	return &Engine{
		jobStore:   jobStore,
		errorStore: errorStore,
		db:         db,
	}
}

// Run wires all pipeline stages and runs the job end to end
func (e *Engine) Run(ctx context.Context, job *models.Job) {
	// mark job as running
	job.Status = models.StatusRunning
	now := time.Now()
	job.StartTime = &now
	e.jobStore.Update(job)

	// create cancellable context for this job
	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// create all channels with buffer sizes from job spec
	bufferSize := 100
	recordsCh := make(chan models.Record, bufferSize)
	validatedCh := make(chan models.Record, bufferSize)
	transformedCh := make(chan models.Record, bufferSize)
	resultCh := make(chan *AggregationResult, 1)
	errorCh := make(chan models.PipelineError, bufferSize)
	progressCh := make(chan ProgressEvent, bufferSize)
	errCollDone := make(chan struct{})
	progDone := make(chan struct{})

	// initialise metrics
	job.Metrics = &models.Metrics{StartTime: now}
	tracker := NewProgressTracker(0, job.Metrics)

	// launch side channel goroutines first
	RunErrorCollector(errorCh, e.errorStore, errCollDone)
	RunProgressTracker(tracker, progressCh, progDone)

	// launch pipeline stages
	go func() {
		progressCh <- ProgressEvent{Type: "stage_start", Stage: "ingestion", Timestamp: time.Now()}
		if err := RunIngestion(jobCtx, job.ID, job.Spec.Sources, recordsCh); err != nil {
			errorCh <- models.PipelineError{
				JobID: job.ID, Stage: "ingestion",
				Message: err.Error(), Timestamp: time.Now(),
			}
		}
		progressCh <- ProgressEvent{Type: "stage_end", Stage: "ingestion", Timestamp: time.Now()}
	}()

	go func() {
		progressCh <- ProgressEvent{Type: "stage_start", Stage: "validation", Timestamp: time.Now()}
		RunValidation(jobCtx, job.Spec.ValidationWorkers, recordsCh, validatedCh, errorCh)
		progressCh <- ProgressEvent{Type: "stage_end", Stage: "validation", Timestamp: time.Now()}
	}()

	go func() {
		progressCh <- ProgressEvent{Type: "stage_start", Stage: "transformation", Timestamp: time.Now()}
		RunTransformation(jobCtx, job.Spec.TransformWorkers, validatedCh, transformedCh, errorCh)
		progressCh <- ProgressEvent{Type: "stage_end", Stage: "transformation", Timestamp: time.Now()}
	}()

	go func() {
		progressCh <- ProgressEvent{Type: "stage_start", Stage: "aggregation", Timestamp: time.Now()}
		RunAggregation(jobCtx, job.Spec.TransformWorkers, "", transformedCh, resultCh)
		progressCh <- ProgressEvent{Type: "stage_end", Stage: "aggregation", Timestamp: time.Now()}
	}()

	// wait for aggregation result then export
	go func() {
		result, ok := <-resultCh
		if !ok {
			return
		}

		progressCh <- ProgressEvent{Type: "stage_start", Stage: "export", Timestamp: time.Now()}
		exporter := NewExporter(e.db)
		if err := exporter.RunExport(job.ID, result, job.Spec.ExportTargets); err != nil {
			errorCh <- models.PipelineError{
				JobID: job.ID, Stage: "export",
				Message: err.Error(), Timestamp: time.Now(),
			}
		}
		progressCh <- ProgressEvent{Type: "stage_end", Stage: "export", Timestamp: time.Now()}

		// close side channels — all pipeline work is done
		close(errorCh)
		close(progressCh)
	}()

	// wait for side channel goroutines to flush
	<-errCollDone
	<-progDone

	// update final job status
	endTime := time.Now()
	job.Metrics.EndTime = &endTime

	select {
	case <-jobCtx.Done():
		job.Status = models.StatusCancelled
		fmt.Printf("job %s cancelled\n", job.ID)
	default:
		job.Status = models.StatusCompleted
	}

	e.jobStore.Update(job)
}
