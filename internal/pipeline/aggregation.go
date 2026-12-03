package pipeline

import (
	"context"
	"math"
	"sync"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// AggregationResult holds the final computed summary
type AggregationResult struct {
	Count   int64              `json:"count"`
	Sum     map[string]float64 `json:"sum"`
	Avg     map[string]float64 `json:"avg"`
	Min     map[string]float64 `json:"min"`
	Max     map[string]float64 `json:"max"`
	GroupBy map[string]int64   `json:"group_by"`
}

// partialAgg holds aggregation computed by one worker
type partialAgg struct {
	Count   int64
	Sum     map[string]float64
	Min     map[string]float64
	Max     map[string]float64
	GroupBy map[string]int64
}

// newPartialAgg initialises a partialAgg with empty maps ready for accumulation.
func newPartialAgg() *partialAgg {
	return &partialAgg{
		Sum:     make(map[string]float64),
		Min:     make(map[string]float64),
		Max:     make(map[string]float64),
		GroupBy: make(map[string]int64),
	}
}

// aggregateRecords computes partial aggregation over a slice of records
func aggregateRecords(records []models.Record, groupByField string) *partialAgg {
	agg := newPartialAgg()

	for _, record := range records {
		agg.Count++

		// sum, min, max for all numeric fields
		for key, val := range record.Fields {
			num, ok := val.(float64)
			if !ok {
				continue
			}

			agg.Sum[key] += num

			if _, exists := agg.Min[key]; !exists {
				agg.Min[key] = num
			} else {
				agg.Min[key] = math.Min(agg.Min[key], num)
			}

			if _, exists := agg.Max[key]; !exists {
				agg.Max[key] = num
			} else {
				agg.Max[key] = math.Max(agg.Max[key], num)
			}
		}

		// group-by count
		if groupByField != "" {
			if groupVal, ok := record.Fields[groupByField].(string); ok {
				agg.GroupBy[groupVal]++
			}
		}
	}

	return agg
}

// mergePartials combines multiple partial results into one final result
func mergePartials(partials []*partialAgg) *AggregationResult {
	final := &AggregationResult{
		Sum:     make(map[string]float64),
		Avg:     make(map[string]float64),
		Min:     make(map[string]float64),
		Max:     make(map[string]float64),
		GroupBy: make(map[string]int64),
	}

	for _, p := range partials {
		final.Count += p.Count

		for k, v := range p.Sum {
			final.Sum[k] += v
		}

		for k, v := range p.Min {
			if _, exists := final.Min[k]; !exists {
				final.Min[k] = v
			} else {
				final.Min[k] = math.Min(final.Min[k], v)
			}
		}

		for k, v := range p.Max {
			if _, exists := final.Max[k]; !exists {
				final.Max[k] = v
			} else {
				final.Max[k] = math.Max(final.Max[k], v)
			}
		}

		for k, v := range p.GroupBy {
			final.GroupBy[k] += v
		}
	}

	// compute averages from totals
	if final.Count > 0 {
		for k, sum := range final.Sum {
			final.Avg[k] = sum / float64(final.Count)
		}
	}

	return final
}

// RunAggregation collects all records, partitions across workers, merges results
func RunAggregation(
	ctx context.Context,
	workerCount int,
	groupByField string,
	transformedCh <-chan models.Record,
	resultCh chan<- *AggregationResult,
) {
	// collect all records first
	var allRecords []models.Record
	for {
		select {
		case <-ctx.Done():
			return
		case record, ok := <-transformedCh:
			if !ok {
				goto aggregate // channel closed, start aggregating
			}
			allRecords = append(allRecords, record)
		}
	}

aggregate:
	if len(allRecords) == 0 {
		resultCh <- &AggregationResult{
			Sum: make(map[string]float64), Avg: make(map[string]float64),
			Min: make(map[string]float64), Max: make(map[string]float64),
			GroupBy: make(map[string]int64),
		}
		return
	}

	// partition records across workers
	partialCh := make(chan *partialAgg, workerCount)
	chunkSize := (len(allRecords) + workerCount - 1) / workerCount

	var wg sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		start := i * chunkSize
		if start >= len(allRecords) {
			break
		}
		end := start + chunkSize
		if end > len(allRecords) {
			end = len(allRecords)
		}

		wg.Add(1)
		go func(chunk []models.Record) {
			defer wg.Done()
			partialCh <- aggregateRecords(chunk, groupByField)
		}(allRecords[start:end])
	}

	// close partialCh when all workers finish
	go func() {
		wg.Wait()
		close(partialCh)
	}()

	// merge all partial results
	var partials []*partialAgg
	for p := range partialCh {
		partials = append(partials, p)
	}

	resultCh <- mergePartials(partials)
}
