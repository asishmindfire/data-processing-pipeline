package pipeline

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// validate checks a single record against all rules
func ValidateRecord(record models.Record) error {
	// Rule 1: Required fields must be present and non-empty
	requiredFields := []string{"id", "name"}
	for _, field := range requiredFields {
		val, ok := record.Raw[field]
		if !ok || val == "" {
			return fmt.Errorf("missing required field: %s", field)
		}
	}

	// Rule 2: Type check — if "age" exists it must be a valid number
	if ageStr, ok := record.Raw["age"]; ok && ageStr != "" {
		if _, err := strconv.Atoi(ageStr); err != nil {
			return fmt.Errorf("field 'age' must be numeric, got: %s", ageStr)
		}
	}

	// Rule 3: Range check — age must be between 0 and 150
	if ageStr, ok := record.Raw["age"]; ok && ageStr != "" {
		age, _ := strconv.Atoi(ageStr)
		if age < 0 || age > 150 {
			return fmt.Errorf("field 'age' out of range: %d", age)
		}
	}

	// Rule 4: Date format check — if "date" exists it must parse correctly
	if dateStr, ok := record.Raw["date"]; ok && dateStr != "" {
		if _, err := time.Parse("2006-01-02", dateStr); err != nil {
			return fmt.Errorf("field 'date' invalid format, expected YYYY-MM-DD: %s", dateStr)
		}
	}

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
