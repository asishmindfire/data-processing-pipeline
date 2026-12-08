package pipeline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
)

// channel buffer size between stages
const bufferSize = 100

// Engine is the pipeline orchestrator. It wires all five stages together,
// creates channels, launches goroutines, and manages the job lifecycle
// from pending → running → completed / cancelled / failed.
type Engine struct {
	jobStore       *store.JobStore
	errorStore     *store.ErrorStore
	db             *sql.DB
	defaultTimeout time.Duration // used when a spec has no timeout_seconds (0 = none)
}

// NewEngine creates an Engine with the given job store, error store, and database.
func NewEngine(jobStore *store.JobStore, errorStore *store.ErrorStore, db *sql.DB) *Engine {
	return &Engine{
		jobStore:   jobStore,
		errorStore: errorStore,
		db:         db,
	}
}

// SetDefaultTimeout sets the timeout applied to jobs whose spec has no
// timeout_seconds. 0 means no timeout.
func (e *Engine) SetDefaultTimeout(d time.Duration) {
	e.defaultTimeout = d
}

// Run executes the job end to end and blocks until it is finished.
// The API calls it in a goroutine; tests call it directly.
//
// Shutdown order (this is what prevents deadlocks):
//  1. every stage runs in its own goroutine, tracked by one WaitGroup
//  2. each stage closes its output channel when it returns, so the next
//     stage always finishes too, even after cancellation
//  3. only when ALL stages are done are errorCh and progressCh closed
//     (closing earlier would make a late sender panic)
//  4. then we wait for the error collector and progress tracker to drain
func (e *Engine) Run(ctx context.Context, job *models.Job) {
	spec := job.Spec
	start := time.Now()

	// ---- timeout + cancellation -------------------------------------
	timeout := e.defaultTimeout
	if spec.TimeoutSeconds > 0 {
		timeout = time.Duration(spec.TimeoutSeconds) * time.Second
	}
	var jobCtx context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		jobCtx, cancel = context.WithTimeout(ctx, timeout) // cancels itself at the deadline
	} else {
		jobCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	// 0 workers would mean nobody reads recordsCh and ingestion would stall
	if spec.ValidationWorkers < 1 {
		spec.ValidationWorkers = 1
	}
	if spec.TransformWorkers < 1 {
		spec.TransformWorkers = 1
	}

	e.jobStore.Update(job.ID, func(j *models.Job) {
		j.Status = models.StatusRunning
		j.StartTime = &start
	})

	// ---- channels ---------------------------------------------------
	recordsCh := make(chan models.Record, bufferSize)
	validatedCh := make(chan models.Record, bufferSize)
	transformedCh := make(chan models.Record, bufferSize)
	resultCh := make(chan *AggregationResult, 1)
	errorCh := make(chan models.PipelineError, bufferSize)
	progressCh := make(chan ProgressEvent, bufferSize)
	errCollDone := make(chan struct{})
	progDone := make(chan struct{})

	// ---- side-channel goroutines ------------------------------------
	tracker := NewProgressTracker(start, func(m models.Metrics) {
		e.jobStore.SetMetrics(job.ID, m)
	})
	RunErrorCollector(errorCh, e.errorStore, errCollDone)
	RunProgressTracker(tracker, progressCh, progDone)

	// stage runs fn as a goroutine with start/end progress events
	var wg sync.WaitGroup
	stage := func(name string, fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			progressCh <- ProgressEvent{Type: EventStageStart, Stage: name, Timestamp: time.Now()}
			fn()
			progressCh <- ProgressEvent{Type: EventStageEnd, Stage: name, Timestamp: time.Now()}
		}()
	}

	// reportErr sends a stage-level error (not tied to one record)
	reportErr := func(stageName string, err error) {
		errorCh <- models.PipelineError{
			JobID: job.ID, Stage: stageName,
			Message: err.Error(), Timestamp: time.Now(),
		}
	}

	var ingestErr, exportErr error
	var result *AggregationResult

	// ---- pipeline stages --------------------------------------------
	stage("ingestion", func() {
		ingestErr = RunIngestion(jobCtx, job.ID, spec.Sources, recordsCh)
		if ingestErr != nil {
			reportErr("ingestion", ingestErr)
		}
	})

	stage("validation", func() {
		RunValidation(jobCtx, spec.ValidationWorkers, recordsCh, validatedCh, errorCh, progressCh)
	})

	stage("transformation", func() {
		RunTransformation(jobCtx, spec.TransformWorkers, spec.TransformationRules, validatedCh, transformedCh, progressCh)
	})

	stage("aggregation", func() {
		RunAggregation(jobCtx, spec.TransformWorkers, AggregationOptions{
			Fields:  spec.AggregationFields,
			GroupBy: spec.GroupBy,
		}, transformedCh, resultCh)
	})

	// export waits for the aggregation result; a closed channel without a
	// value means the job was cancelled or timed out
	wg.Add(1)
	go func() {
		defer wg.Done()
		r, ok := <-resultCh
		if !ok || jobCtx.Err() != nil {
			return
		}
		result = r

		progressCh <- ProgressEvent{Type: EventStageStart, Stage: "export", Timestamp: time.Now()}
		exportErr = NewExporter(e.db).RunExport(job.ID, r, spec.ExportTargets)
		if exportErr != nil {
			reportErr("export", exportErr)
		}
		progressCh <- ProgressEvent{Type: EventStageEnd, Stage: "export", Timestamp: time.Now()}
	}()

	// ---- shutdown -----------------------------------------------------
	wg.Wait()              // all stages finished (normally or by cancellation)
	ctxErr := jobCtx.Err() // read before the deferred cancel() runs

	if errors.Is(ctxErr, context.DeadlineExceeded) {
		reportErr("engine", fmt.Errorf("job timed out after %s", timeout))
	}

	close(errorCh)
	close(progressCh)
	<-errCollDone // all errors saved
	<-progDone    // all metrics applied

	// ---- final status ---------------------------------------------------
	end := time.Now()
	metrics := tracker.Snapshot() // safe: tracker goroutine has exited
	metrics.EndTime = &end

	var status models.JobStatus
	switch {
	case errors.Is(ctxErr, context.Canceled):
		status = models.StatusCancelled
	case errors.Is(ctxErr, context.DeadlineExceeded):
		status = models.StatusFailed
	case exportErr != nil:
		status = models.StatusFailed
	case ingestErr != nil && metrics.IngestedCount == 0:
		status = models.StatusFailed // no source produced any data
	default:
		status = models.StatusCompleted
		metrics.PercentComplete = 100
		metrics.PendingCount = 0
	}

	e.jobStore.Update(job.ID, func(j *models.Job) {
		j.Status = status
		j.EndTime = &end
		j.Metrics = &metrics
		j.Result = result
	})

	log.Printf("job %s %s: ingested=%d processed=%d errors=%d in %s",
		job.ID, status, metrics.IngestedCount, metrics.ProcessedCount,
		metrics.ErrorCount, end.Sub(start).Round(time.Millisecond))
}
