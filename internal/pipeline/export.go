package pipeline

import (
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// Exporter handles writing results to configured targets
type Exporter struct {
	db *sql.DB
}

// NewExporter creates an Exporter backed by the given SQLite database.
func NewExporter(db *sql.DB) *Exporter {
	return &Exporter{db: db}
}

// RunExport writes the aggregation result to all configured export targets
func (e *Exporter) RunExport(jobID string, result *AggregationResult, targets []models.ExportTarget) error {
	for _, target := range targets {
		var err error

		switch target.Type {
		case "db":
			err = e.exportToDB(jobID, result)
		case "csv":
			err = e.exportToCSV(target.Path, result)
		case "json":
			err = e.exportToJSON(target.Path, result)
		default:
			err = fmt.Errorf("unknown export target type: %s", target.Type)
		}

		if err != nil {
			return fmt.Errorf("export to %s failed: %w", target.Type, err)
		}
	}
	return nil
}

// exportToDB inserts the aggregation result into SQLite job_results table
func (e *Exporter) exportToDB(jobID string, result *AggregationResult) error {
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal result: %w", err)
	}

	_, err = e.db.Exec(
		`INSERT INTO job_results (job_id, result) VALUES (?, ?)`,
		jobID, string(data),
	)
	return err
}

// exportToCSV writes aggregation result as a flat CSV file
func (e *Exporter) exportToCSV(path string, result *AggregationResult) error {
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create csv file: %w", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// write header
	writer.Write([]string{"metric", "field", "value"})

	// write count
	writer.Write([]string{"count", "total", strconv.FormatInt(result.Count, 10)})

	// write sum, avg, min, max per field
	for field, val := range result.Sum {
		writer.Write([]string{"sum", field, strconv.FormatFloat(val, 'f', 2, 64)})
	}
	for field, val := range result.Avg {
		writer.Write([]string{"avg", field, strconv.FormatFloat(val, 'f', 2, 64)})
	}
	for field, val := range result.Min {
		writer.Write([]string{"min", field, strconv.FormatFloat(val, 'f', 2, 64)})
	}
	for field, val := range result.Max {
		writer.Write([]string{"max", field, strconv.FormatFloat(val, 'f', 2, 64)})
	}

	// write group_by counts
	for group, count := range result.GroupBy {
		writer.Write([]string{"group_by", group, strconv.FormatInt(count, 10)})
	}

	return nil
}

// exportToJSON writes the full aggregation result as a JSON file
func (e *Exporter) exportToJSON(path string, result *AggregationResult) error {
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create json file: %w", err)
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}
