package pipeline

import (
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// Progress event types sent on progressCh.
const (
	EventRecordIngested  = "record_ingested"  // a record arrived from a source
	EventRecordProcessed = "record_processed" // a record finished transformation
	EventRecordError     = "record_error"     // a record was rejected
	EventStageStart      = "stage_start"
	EventStageEnd        = "stage_end"
)

// ProgressEvent is sent by pipeline stages to report progress.
type ProgressEvent struct {
	Type      string    // one of the Event* constants
	Stage     string    // for stage events: "ingestion", "validation", ...
	Timestamp time.Time // for stage events
}

// ProgressTracker owns a job's live metrics.
//
// Only the tracker goroutine (RunProgressTracker) touches `metrics`, so no
// mutex is needed here. After each event it hands a *copy* to publish
// (usually JobStore.SetMetrics), which is what API readers see.
type ProgressTracker struct {
	metrics   models.Metrics
	stageFrom map[string]time.Time // stage -> start time
	publish   func(models.Metrics)
}

// NewProgressTracker creates a tracker. publish is called with a snapshot
// of the metrics after every event; it may be nil.
func NewProgressTracker(start time.Time, publish func(models.Metrics)) *ProgressTracker {
	if publish == nil {
		publish = func(models.Metrics) {}
	}
	return &ProgressTracker{
		metrics:   models.Metrics{StartTime: start},
		stageFrom: make(map[string]time.Time),
		publish:   publish,
	}
}

// apply updates the metrics for one event.
func (t *ProgressTracker) apply(event ProgressEvent) {
	m := &t.metrics

	switch event.Type {
	case EventRecordIngested:
		m.IngestedCount++
	case EventRecordProcessed:
		m.ProcessedCount++
	case EventRecordError:
		m.ErrorCount++
	case EventStageStart:
		t.stageFrom[event.Stage] = event.Timestamp
	case EventStageEnd:
		if start, ok := t.stageFrom[event.Stage]; ok {
			end := event.Timestamp
			m.StageLatencies = append(m.StageLatencies, models.StageLatency{
				Stage:      event.Stage,
				StartTime:  start,
				EndTime:    &end,
				DurationMs: end.Sub(start).Milliseconds(),
			})
		}
	}

	done := m.ProcessedCount + m.ErrorCount
	m.PendingCount = m.IngestedCount - done

	// The total is unknown while sources are still streaming, so percent is
	// "share of records seen so far that have left the pipeline". The engine
	// sets it to 100 when the job completes.
	if m.IngestedCount > 0 {
		m.PercentComplete = float64(done) / float64(m.IngestedCount) * 100
	}
	if elapsed := time.Since(m.StartTime).Seconds(); elapsed > 0 {
		m.RecordsPerSec = float64(done) / elapsed
	}
}

// Snapshot returns a copy of the current metrics. Only call it from the
// tracker goroutine, or after RunProgressTracker has finished.
func (t *ProgressTracker) Snapshot() models.Metrics {
	return t.metrics.Clone()
}

// RunProgressTracker listens on progressCh until it is closed, updating and
// publishing metrics after each event. doneCh is closed when it exits.
func RunProgressTracker(
	tracker *ProgressTracker,
	progressCh <-chan ProgressEvent,
	doneCh chan<- struct{},
) {
	go func() {
		defer close(doneCh)

		for event := range progressCh {
			tracker.apply(event)
			tracker.publish(tracker.Snapshot())
		}
	}()
}
