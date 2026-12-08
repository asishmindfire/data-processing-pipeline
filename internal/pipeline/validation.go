package pipeline

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// Schema detection.
//
// Schema A (people data: testdata/sample.*, JSONPlaceholder users, CoinGecko):
//
//	a record that has any of name/age/salary/date is treated as a "person"
//	record and must have a non-empty id and name; age must be 0-150 and
//	date must be YYYY-MM-DD when present.
//
// Schema B (hw_200.csv): Index + Height(Inches) + Weight(Pounds), all numeric.
// Schema C (anything else, e.g. JSONPlaceholder posts, Open-Meteo):
//
//	passthrough, only checks the record is not empty.
var personFields = []string{"name", "age", "salary", "date"}

// ValidateRecord checks a record against the schema rules above.
func ValidateRecord(record models.Record) error {
	if len(record.Raw) == 0 {
		return fmt.Errorf("empty record: no fields present")
	}

	if isSchemaB(record.Raw) {
		return validateSchemaB(record.Raw)
	}
	if isSchemaA(record.Raw) {
		return validateSchemaA(record.Raw)
	}
	return nil // Schema C: passthrough
}

func isSchemaA(raw map[string]string) bool {
	for _, f := range personFields {
		if _, ok := raw[f]; ok {
			return true
		}
	}
	return false
}

func isSchemaB(raw map[string]string) bool {
	_, hasIndex := raw["Index"]
	_, hasHeight := raw["Height(Inches)"]
	return hasIndex && hasHeight
}

func validateSchemaA(raw map[string]string) error {
	// required fields must be present AND non-empty
	for _, f := range []string{"id", "name"} {
		if raw[f] == "" {
			return fmt.Errorf("missing required field: %s", f)
		}
	}

	// age must be numeric and in range if present
	if ageStr := raw["age"]; ageStr != "" {
		age, err := strconv.Atoi(ageStr)
		if err != nil {
			return fmt.Errorf("field 'age' must be numeric, got: %s", ageStr)
		}
		if age < 0 || age > 150 {
			return fmt.Errorf("field 'age' out of range (0-150): %d", age)
		}
	}

	// salary must be numeric if present
	if salary := raw["salary"]; salary != "" {
		if _, err := strconv.ParseFloat(salary, 64); err != nil {
			return fmt.Errorf("field 'salary' must be numeric, got: %s", salary)
		}
	}

	// date must be YYYY-MM-DD if present
	if dateStr := raw["date"]; dateStr != "" {
		if _, err := time.Parse("2006-01-02", dateStr); err != nil {
			return fmt.Errorf("field 'date' invalid format, expected YYYY-MM-DD: %s", dateStr)
		}
	}
	return nil
}

func validateSchemaB(raw map[string]string) error {
	for _, f := range []string{"Index", "Height(Inches)", "Weight(Pounds)"} {
		v, ok := raw[f]
		if !ok {
			continue // Weight is optional
		}
		if _, err := strconv.ParseFloat(v, 64); err != nil {
			return fmt.Errorf("field '%s' must be numeric, got: %s", f, v)
		}
	}
	return nil
}

// RunValidation runs N worker goroutines (fan-out) that read from recordsCh.
// Valid records go to validatedCh; invalid ones go to errorCh.
// Every record received is reported to progressCh as "record_ingested",
// and every rejected one as "record_error".
//
// It blocks until all workers finish, then closes validatedCh.
func RunValidation(
	ctx context.Context,
	workerCount int,
	recordsCh <-chan models.Record,
	validatedCh chan<- models.Record,
	errorCh chan<- models.PipelineError,
	progressCh chan<- ProgressEvent,
) {
	defer close(validatedCh)

	var wg sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for {
				select {
				case <-ctx.Done():
					return

				case record, ok := <-recordsCh:
					if !ok {
						return // channel closed, no more records
					}
					progressCh <- ProgressEvent{Type: EventRecordIngested}

					if err := ValidateRecord(record); err != nil {
						// invalid: report it, do NOT forward it
						errorCh <- models.PipelineError{
							JobID:     record.JobID,
							Stage:     "validation",
							Message:   err.Error(),
							Record:    fmt.Sprintf("%v", record.Raw),
							Timestamp: time.Now(),
						}
						progressCh <- ProgressEvent{Type: EventRecordError}
						continue
					}

					// valid: forward to the next stage (unless cancelled)
					select {
					case validatedCh <- record:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}

	wg.Wait()
}
