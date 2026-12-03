package models

import "time"

// StageLatency tracks how long each pipeline stage took
type StageLatency struct {
	Stage      string     `json:"stage"`       // "ingestion", "validation", etc.
	StartTime  time.Time  `json:"start_time"`
	EndTime    *time.Time `json:"end_time"`    // nil if stage still running
	DurationMs int64      `json:"duration_ms"` // duration in milliseconds
}

// Metrics holds live progress and performance data for a running job
type Metrics struct {
	ProcessedCount  int64          `json:"processed_count"`  // total records processed
	ErrorCount      int64          `json:"error_count"`      // total failed records
	PercentComplete float64        `json:"percent_complete"` // 0.0 to 100.0
	RecordsPerSec   float64        `json:"records_per_sec"`  // throughput rate
	StageLatencies  []StageLatency `json:"stage_latencies"`  // per-stage timing
	StartTime       time.Time      `json:"start_time"`
	EndTime         *time.Time     `json:"end_time"` // nil if still running
}
