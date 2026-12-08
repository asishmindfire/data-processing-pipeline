package pipeline

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// DefaultTransformationRules is used when a job spec has no
// transformation_rules. Keys and values are field names (old -> new).
var DefaultTransformationRules = map[string]string{"salary": "annual_income"}

// TransformRecord applies the default rules. Kept for convenience and tests.
func TransformRecord(record models.Record) models.Record {
	return TransformRecordWithRules(record, DefaultTransformationRules)
}

// TransformRecordWithRules applies all transformations to a single record:
//
//  1. Normalise: trim whitespace, lowercase keys
//  2. Type conversion: numbers -> float64
//  3. Type conversion: YYYY-MM-DD -> time.Time
//  4. Otherwise keep the string
//  5. Enrichment: add name_upper when a name exists
//  6. Renaming: apply rules {"old": "new"} from the job spec
func TransformRecordWithRules(record models.Record, rules map[string]string) models.Record {
	fields := make(map[string]interface{}, len(record.Raw)+1)

	for key, val := range record.Raw {
		// Rule 1: normalise
		key = strings.TrimSpace(strings.ToLower(key))
		val = strings.TrimSpace(val)

		// Rule 2: numeric
		if num, err := strconv.ParseFloat(val, 64); err == nil {
			fields[key] = num
			continue
		}

		// Rule 3: date
		if t, err := time.Parse("2006-01-02", val); err == nil {
			fields[key] = t
			continue
		}

		// Rule 4: keep as string
		fields[key] = val
	}

	// Rule 5: enrichment
	if name, ok := fields["name"].(string); ok {
		fields["name_upper"] = strings.ToUpper(name)
	}

	// Rule 6: renaming
	for from, to := range rules {
		from = strings.TrimSpace(strings.ToLower(from))
		to = strings.TrimSpace(strings.ToLower(to))
		if from == "" || to == "" || from == to {
			continue
		}
		if v, ok := fields[from]; ok {
			fields[to] = v
			delete(fields, from)
		}
	}

	record.Fields = fields
	return record
}

// RunTransformation runs M worker goroutines (fan-out) that transform
// records from validatedCh and send them to transformedCh. Every record
// that completes is reported to progressCh as "record_processed".
//
// If rules is empty, DefaultTransformationRules is used.
// It blocks until all workers finish, then closes transformedCh.
func RunTransformation(
	ctx context.Context,
	workerCount int,
	rules map[string]string,
	validatedCh <-chan models.Record,
	transformedCh chan<- models.Record,
	progressCh chan<- ProgressEvent,
) {
	defer close(transformedCh)

	if len(rules) == 0 {
		rules = DefaultTransformationRules
	}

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

					transformed := TransformRecordWithRules(record, rules)

					select {
					case transformedCh <- transformed:
						progressCh <- ProgressEvent{Type: EventRecordProcessed}
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}

	wg.Wait()
}
