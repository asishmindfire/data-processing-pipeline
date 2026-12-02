package models

import "time"

type JobStatus string

const (
	StatusPending   JobStatus = "pending"   // created, not started yet
	StatusRunning   JobStatus = "running"   // pipeline is active
	StatusCompleted JobStatus = "completed" // finished successfully
	StatusCancelled JobStatus = "cancelled" // stopped by user
	StatusFailed    JobStatus = "failed"    // crashed with error
)

type InputSource struct {
	Type string `json:"type"` // "csv", "json", "api"
	URL  string `json:"url"`  // where to fetch data from
}

type ExportTarget struct {
	Type string `json:"type"` // "db", "csv", "json"
	Path string `json:"path"` // file path or db table name
}

type JobSpec struct {
	Sources             []InputSource     `json:"sources"`
	TransformationRules map[string]string `json:"transformation_rules"`
	AggregationFields   []string          `json:"aggregation_fields"`
	ExportTargets       []ExportTarget    `json:"export_targets"`
	ValidationWorkers   int               `json:"validation_workers"`
	TransformWorkers    int               `json:"transform_workers"`
}

type Job struct {
	ID        string     `json:"id"`
	Spec      JobSpec    `json:"spec"`
	Status    JobStatus  `json:"status"`
	Metrics   *Metrics   `json:"metrics"`
	Progress  float64    `json:"progress"` // 0.0 to 100.0
	StartTime *time.Time `json:"start_time"`
	EndTime   *time.Time `json:"end_time"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

type PipelineError struct {
	ID        int64     `json:"id"`
	JobID     string    `json:"job_id"`
	Stage     string    `json:"stage"`   // "validation", "transformation", etc.
	Message   string    `json:"message"` // what went wrong
	Record    string    `json:"record"`  // the raw record that failed (as JSON string)
	Timestamp time.Time `json:"timestamp"`
}
