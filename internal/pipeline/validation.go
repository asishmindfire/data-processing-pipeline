package pipeline

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// ValidateRecord checks a record against all known schema rules.
// Schema A: sample data        — requires id, name
// Schema B: hw_200.csv         — requires Index, Height(Inches)"
// Schema C: external APIs      — passthrough, only checks non-empty record
func ValidateRecord(record models.Record) error {
	if len(record.Raw) == 0 {
		return fmt.Errorf("empty record: no fields present")
	}

	// detect which schema applies
	_, hasID   := record.Raw["id"]
	_, hasName := record.Raw["name"]
	_, hasIndex  := record.Raw["Index"]
	_, hasHeight := record.Raw[`Height(Inches)"`]

	isSchemaA := hasID && hasName
	isSchemaB := hasIndex && hasHeight

	// Schema A — sample testdata (id, name, age, salary, date)
	if isSchemaA {
		// age must be numeric if present
		if ageStr, ok := record.Raw["age"]; ok && ageStr != "" {
			age, err := strconv.Atoi(ageStr)
			if err != nil {
				return fmt.Errorf("field 'age' must be numeric, got: %s", ageStr)
			}
			if age < 0 || age > 150 {
				return fmt.Errorf("field 'age' out of range: %d", age)
			}
		}
		// date must be YYYY-MM-DD if present
		if dateStr, ok := record.Raw["date"]; ok && dateStr != "" {
			if _, err := time.Parse("2006-01-02", dateStr); err != nil {
				return fmt.Errorf("field 'date' invalid format, expected YYYY-MM-DD: %s", dateStr)
			}
		}
		return nil
	}

	// Schema B — hw_200.csv (Index, Height, Weight)
	if isSchemaB {
		if _, err := strconv.ParseFloat(record.Raw[`Height(Inches)"`], 64); err != nil {
			return fmt.Errorf("field 'Height' must be numeric, got: %s", record.Raw[`Height(Inches)"`])
		}
		if weightStr, ok := record.Raw["Weight(Pounds)"]; ok {
			if _, err := strconv.ParseFloat(weightStr, 64); err != nil {
				return fmt.Errorf("field 'Weight' must be numeric, got: %s", weightStr)
			}
		}
		return nil
	}

	// Schema C — external APIs (CoinGecko, RandomUser, Open-Meteo, JSONPlaceholder)
	// passthrough: record is non-empty, let transformation handle it
	return nil
}

// RunValidation launches N worker goroutines to validate records
func RunValidation(
	ctx context.Context,
	workerCount int,
	recordsCh <-chan models.Record,
	validatedCh chan<- models.Record,
	errorCh chan<- models.PipelineError,
) {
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

					if err := ValidateRecord(record); err != nil {
						// send to error channel, do NOT forward
						errorCh <- models.PipelineError{
							JobID:     record.JobID,
							Stage:     "validation",
							Message:   err.Error(),
							Record:    fmt.Sprintf("%v", record.Raw),
							Timestamp: time.Now(),
						}
					} else {
						// valid — forward to next stage
						validatedCh <- record
					}
				}
			}
		}()
	}

	// close validatedCh when all workers are done
	go func() {
		wg.Wait()
		close(validatedCh)
	}()
}
