package pipeline

import (
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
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

// RunExport writes the aggregation result to all configured export targets.
// It tries every target and returns all failures joined together.
func (e *Exporter) RunExport(jobID string, result *AggregationResult, targets []models.ExportTarget) error {
	var errs []error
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
			errs = append(errs, fmt.Errorf("export to %s failed: %w", target.Type, err))
		}
	}
	return errors.Join(errs...) // nil when errs is empty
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

// createFile creates path, including any missing parent folders.
func createFile(path string) (*os.File, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create folder %s: %w", dir, err)
		}
	}
	return os.Create(path)
}

// sortedKeys returns map keys in alphabetical order, so exported files
// are stable and easy to compare between runs.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// exportToCSV writes aggregation result as a flat CSV file:
// metric,field,value
func (e *Exporter) exportToCSV(path string, result *AggregationResult) error {
	file, err := createFile(path)
	if err != nil {
		return fmt.Errorf("create csv file: %w", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)

	writer.Write([]string{"metric", "field", "value"})
	writer.Write([]string{"count", "total", strconv.FormatInt(result.Count, 10)})

	for _, metric := range []struct {
		name   string
		values map[string]float64
	}{
		{"sum", result.Sum}, {"avg", result.Avg}, {"min", result.Min}, {"max", result.Max},
	} {
		for _, field := range sortedKeys(metric.values) {
			writer.Write([]string{metric.name, field, strconv.FormatFloat(metric.values[field], 'f', 2, 64)})
		}
	}

	for _, group := range sortedKeys(result.GroupBy) {
		writer.Write([]string{"group_by", group, strconv.FormatInt(result.GroupBy[group], 10)})
	}

	writer.Flush()
	return writer.Error() // reports any write failure (e.g. disk full)
}

// exportToJSON writes the full aggregation result as a JSON file
func (e *Exporter) exportToJSON(path string, result *AggregationResult) error {
	file, err := createFile(path)
	if err != nil {
		return fmt.Errorf("create json file: %w", err)
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}
