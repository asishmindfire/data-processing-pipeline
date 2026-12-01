package models

import "time"

// SourceType identifies where a record came from
type SourceType string

const (
	SourceCSV  SourceType = "csv"
	SourceJSON SourceType = "json"
	SourceAPI  SourceType = "api"
)

// Record represents a single data record flowing through the pipeline
type Record struct {
	ID        string                 // unique record identifier
	JobID     string                 // which pipeline job this belongs to
	Source    SourceType             // where it came from: csv, json, api
	Raw       map[string]string      // raw unparsed fields as key-value strings
	Fields    map[string]interface{} // parsed and typed fields after transformation
	CreatedAt time.Time              // when this record was ingested
}
