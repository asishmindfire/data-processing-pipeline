package models

import "time"

// StageLatency tracks how long each pipeline stage took
type StageLatency struct {
	Stage      string     `json:"stage"` // "ingestion", "validation", etc.
	StartTime  time.Time  `json:"start_time"`
	EndTime    *time.Time `json:"end_time"`    // nil if stage still running
	DurationMs int64      `json:"duration_ms"` // duration in milliseconds
}

// Metrics holds live progress and performance data for a job.
//
// Counting model:
//
//	ingested = records read from all sources so far
//	processed = records that passed validation and transformation
//	errors    = records rejected by validation
//	pending   = ingested - processed - errors (still inside the pipeline)
type Metrics struct {
	IngestedCount   int64          `json:"ingested_count"`
	ProcessedCount  int64          `json:"processed_count"`
	ErrorCount      int64          `json:"error_count"`
	PendingCount    int64          `json:"pending_count"`
	PercentComplete float64        `json:"percent_complete"` // 0.0 to 100.0
	RecordsPerSec   float64        `json:"records_per_sec"`
	StageLatencies  []StageLatency `json:"stage_latencies"`
	StartTime       time.Time      `json:"start_time"`
	EndTime         *time.Time     `json:"end_time"` // nil while running
}

// Clone returns a deep copy, so a snapshot can be handed to API readers
// while the pipeline keeps updating its own copy.
func (m Metrics) Clone() Metrics {
	c := m
	c.StageLatencies = append([]StageLatency(nil), m.StageLatencies...)
	return c
}
