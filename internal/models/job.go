package models

import (
	"fmt"
	"time"
)

// JobStatus represents the current lifecycle state of a pipeline job.
type JobStatus string

const (
	StatusPending   JobStatus = "pending"   // created, not started yet
	StatusRunning   JobStatus = "running"   // pipeline is active
	StatusCompleted JobStatus = "completed" // finished successfully
	StatusCancelled JobStatus = "cancelled" // stopped by user
	StatusFailed    JobStatus = "failed"    // crashed, timed out, or could not export
)

// InputSource defines a single data source for the pipeline.
type InputSource struct {
	Type string `json:"type" example:"csv"`                             // "csv", "json", "api"
	URL  string `json:"url" example:"http://localhost:9000/sample.csv"` // where to fetch data from
}

// ExportTarget defines where the pipeline should write its output.
type ExportTarget struct {
	Type string `json:"type" example:"json"`        // "db", "csv", "json"
	Path string `json:"path" example:"result.json"` // file path (ignored for "db")
}

// JobSpec is the user-supplied configuration for a pipeline job.
// It defines input sources, transformation rules, aggregation config,
// export targets, worker pool sizes, and an optional timeout.
type JobSpec struct {
	Sources []InputSource `json:"sources"`

	// TransformationRules renames fields: {"old_field": "new_field"}.
	// Field names are matched after normalisation (trimmed + lowercased).
	// When empty, the default rule {"salary": "annual_income"} is used.
	TransformationRules map[string]string `json:"transformation_rules"`

	// AggregationFields limits sum/avg/min/max to these numeric fields.
	// When empty, every numeric field is aggregated.
	AggregationFields []string `json:"aggregation_fields"`

	// GroupBy is the field whose values are counted in the "group_by" result.
	// Optional; e.g. "userid" counts records per user.
	GroupBy string `json:"group_by"`

	ExportTargets     []ExportTarget `json:"export_targets"`
	ValidationWorkers int            `json:"validation_workers" example:"3"`
	TransformWorkers  int            `json:"transform_workers" example:"3"`

	// TimeoutSeconds stops the job if it runs longer than this. 0 = server default.
	TimeoutSeconds int `json:"timeout_seconds" example:"60"`
}

// valid values for source and export types
var (
	validSourceTypes = map[string]bool{"csv": true, "json": true, "api": true}
	validExportTypes = map[string]bool{"db": true, "csv": true, "json": true}
)

// Validate checks that the spec makes sense before a job is created,
// so the client gets a 400 straight away instead of a job that fails later.
func (s JobSpec) Validate() error {
	if len(s.Sources) == 0 {
		return fmt.Errorf("at least one source is required")
	}
	for i, src := range s.Sources {
		if !validSourceTypes[src.Type] {
			return fmt.Errorf("sources[%d].type %q is invalid: use csv, json or api", i, src.Type)
		}
		if src.URL == "" {
			return fmt.Errorf("sources[%d].url is required", i)
		}
	}
	for i, t := range s.ExportTargets {
		if !validExportTypes[t.Type] {
			return fmt.Errorf("export_targets[%d].type %q is invalid: use db, csv or json", i, t.Type)
		}
		if (t.Type == "csv" || t.Type == "json") && t.Path == "" {
			return fmt.Errorf("export_targets[%d].path is required for %s export", i, t.Type)
		}
	}
	if s.ValidationWorkers < 0 || s.TransformWorkers < 0 {
		return fmt.Errorf("worker counts cannot be negative")
	}
	if s.TimeoutSeconds < 0 {
		return fmt.Errorf("timeout_seconds cannot be negative")
	}
	return nil
}

// Job represents a single pipeline run, including its spec, runtime state,
// live metrics, final result, and start/end timestamps.
type Job struct {
	ID        string             `json:"id"`
	Spec      JobSpec            `json:"spec"`
	Status    JobStatus          `json:"status"`
	Metrics   *Metrics           `json:"metrics"`
	Result    *AggregationResult `json:"result,omitempty"`
	StartTime *time.Time         `json:"start_time"`
	EndTime   *time.Time         `json:"end_time"`
	CreatedAt time.Time          `json:"created_at"`
	UpdatedAt time.Time          `json:"updated_at"`
}

// PipelineError records a single failed record from any pipeline stage.
// It captures the stage name, error message, raw record, and timestamp
// for querying via the errors API endpoint.
type PipelineError struct {
	ID        int64     `json:"id"`
	JobID     string    `json:"job_id"`
	Stage     string    `json:"stage"`   // "validation", "transformation", etc.
	Message   string    `json:"message"` // what went wrong
	Record    string    `json:"record"`  // the raw record that failed
	Timestamp time.Time `json:"timestamp"`
}
