package pipeline

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// transform applies all transformation rules to a single record
func TransformRecord(record models.Record) models.Record {
	fields := make(map[string]interface{})

	for key, val := range record.Raw {

		// Rule 1: Normalize — trim whitespace and lowercase the key
		key = strings.TrimSpace(strings.ToLower(key))
		val = strings.TrimSpace(val)

		// Rule 2: Type conversion — try numeric first
		if num, err := strconv.ParseFloat(val, 64); err == nil {
			fields[key] = num
			continue
		}

		// Rule 3: Type conversion — try date format YYYY-MM-DD
		if t, err := time.Parse("2006-01-02", val); err == nil {
			fields[key] = t
			continue
		}

		// Rule 4: Keep as string if no conversion matched
		fields[key] = val
	}

	// Rule 5: Field enrichment — add a derived field
	if name, ok := fields["name"].(string); ok {
		fields["name_upper"] = strings.ToUpper(name)
	}

	// Rule 6: Field renaming — rename "salary" to "annual_income"
	if salary, ok := fields["salary"]; ok {
		fields["annual_income"] = salary
		delete(fields, "salary")
	}

	record.Fields = fields
	return record
}

// RunTransformation launches M worker goroutines to transform records
func RunTransformation(
	ctx context.Context,
	workerCount int,
	validatedCh <-chan models.Record,
	transformedCh chan<- models.Record,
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

				case record, ok := <-validatedCh:
					if !ok {
						return // channel closed, no more records
					}

					transformed := TransformRecord(record)
					transformedCh <- transformed
				}
			}
		}()
	}

	// close transformedCh when all workers finish
	go func() {
		wg.Wait()
		close(transformedCh)
	}()
}
