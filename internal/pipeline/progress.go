package pipeline

import (
	"sync/atomic"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// ProgressEvent is sent by pipeline stages to report progress
type ProgressEvent struct {
	Type      string // "record_processed", "record_error", "stage_start", "stage_end"
	Stage     string // "ingestion", "validation", "transformation", "aggregation", "export"
	Timestamp time.Time
}

// ProgressTracker holds live metrics for a running job.
// processed and errors are updated atomically to allow concurrent writes
// from multiple worker goroutines without mutex overhead.
type ProgressTracker struct {
	processed  atomic.Int64
	errors     atomic.Int64
	totalCount int64
	startTime  time.Time
	metrics    *models.Metrics
	latencies  map[string]time.Time // stage → start time
}

// NewProgressTracker creates a ProgressTracker that updates the given Metrics pointer.
// totalCount is the expected total number of records (used for percent complete).
func NewProgressTracker(totalCount int64, metrics *models.Metrics) *ProgressTracker {
	return &ProgressTracker{
		totalCount: totalCount,
		startTime:  time.Now(),
		metrics:    metrics,
		latencies:  make(map[string]time.Time),
	}
}

// RunProgressTracker listens on progressCh and updates metrics
func RunProgressTracker(
	tracker *ProgressTracker,
	progressCh <-chan ProgressEvent,
	doneCh chan<- struct{},
) {
	go func() {
		defer close(doneCh)

		for event := range progressCh {
			switch event.Type {

			case "record_processed":
				tracker.processed.Add(1)

			case "record_error":
				tracker.errors.Add(1)

			case "stage_start":
				tracker.latencies[event.Stage] = event.Timestamp

			case "stage_end":
				start, ok := tracker.latencies[event.Stage]
				if ok {
					durationMs := event.Timestamp.Sub(start).Milliseconds()
					endTime := event.Timestamp
					tracker.metrics.StageLatencies = append(
						tracker.metrics.StageLatencies,
						models.StageLatency{
							Stage:      event.Stage,
							StartTime:  start,
							EndTime:    &endTime,
							DurationMs: durationMs,
						},
					)
				}
			}

			// update metrics after every event
			processed := tracker.processed.Load()
			errors := tracker.errors.Load()
			elapsed := time.Since(tracker.startTime).Seconds()

			tracker.metrics.ProcessedCount = processed
			tracker.metrics.ErrorCount = errors

			// calculate records/sec rate
			if elapsed > 0 {
				tracker.metrics.RecordsPerSec = float64(processed) / elapsed
			}

			// calculate percent complete
			if tracker.totalCount > 0 {
				tracker.metrics.PercentComplete = float64(processed) / float64(tracker.totalCount) * 100
			}
		}
	}()
}
