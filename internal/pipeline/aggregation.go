package pipeline

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// AggregationResult is kept as an alias so existing code in this package
// can keep using the short name. The type itself lives in models.
type AggregationResult = models.AggregationResult

// AggregationOptions comes from the job spec.
type AggregationOptions struct {
	Fields  []string // numeric fields to aggregate; empty = all numeric fields
	GroupBy string   // field to count values of; empty = no group-by
}

// partialAgg holds aggregation computed by one worker
type partialAgg struct {
	Count   int64
	Sum     map[string]float64
	Min     map[string]float64
	Max     map[string]float64
	N       map[string]int64 // how many records had a number for this field
	GroupBy map[string]int64
}

func newPartialAgg() *partialAgg {
	return &partialAgg{
		Sum:     make(map[string]float64),
		Min:     make(map[string]float64),
		Max:     make(map[string]float64),
		N:       make(map[string]int64),
		GroupBy: make(map[string]int64),
	}
}

// aggregateRecords computes a partial aggregation over a slice of records
func aggregateRecords(records []models.Record, opts AggregationOptions) *partialAgg {
	agg := newPartialAgg()

	// build a lookup set of wanted fields (lowercased, like transformed keys)
	var wanted map[string]bool
	if len(opts.Fields) > 0 {
		wanted = make(map[string]bool, len(opts.Fields))
		for _, f := range opts.Fields {
			wanted[strings.ToLower(strings.TrimSpace(f))] = true
		}
	}
	groupBy := strings.ToLower(strings.TrimSpace(opts.GroupBy))

	for _, record := range records {
		agg.Count++

		for key, val := range record.Fields {
			num, ok := val.(float64)
			if !ok {
				continue
			}
			if wanted != nil && !wanted[key] {
				continue
			}

			agg.Sum[key] += num
			agg.N[key]++

			if cur, exists := agg.Min[key]; !exists || num < cur {
				agg.Min[key] = num
			}
			if cur, exists := agg.Max[key]; !exists || num > cur {
				agg.Max[key] = num
			}
		}

		// group-by count (works for strings, numbers and dates)
		if groupBy != "" {
			if v, ok := record.Fields[groupBy]; ok {
				agg.GroupBy[fmt.Sprint(v)]++
			}
		}
	}

	return agg
}

// mergePartials combines partial results from all workers (fan-in).
func mergePartials(partials []*partialAgg) *AggregationResult {
	final := models.NewAggregationResult()
	n := make(map[string]int64)

	for _, p := range partials {
		final.Count += p.Count

		for k, v := range p.Sum {
			final.Sum[k] += v
		}
		for k, v := range p.N {
			n[k] += v
		}
		for k, v := range p.Min {
			if cur, exists := final.Min[k]; !exists {
				final.Min[k] = v
			} else {
				final.Min[k] = math.Min(cur, v)
			}
		}
		for k, v := range p.Max {
			if cur, exists := final.Max[k]; !exists {
				final.Max[k] = v
			} else {
				final.Max[k] = math.Max(cur, v)
			}
		}
		for k, v := range p.GroupBy {
			final.GroupBy[k] += v
		}
	}

	// average = total / number of records that actually had this field
	// (not / all records, which would be wrong when sources have different fields)
	for k, sum := range final.Sum {
		if n[k] > 0 {
			final.Avg[k] = sum / float64(n[k])
		}
	}

	return final
}

// RunAggregation collects all transformed records, splits them across
// workerCount goroutines for partial aggregation, merges the partials and
// sends the final result on resultCh.
//
// resultCh is always closed when this returns. If the job is cancelled,
// nothing is sent, so the receiver sees a closed channel and knows to stop.
func RunAggregation(
	ctx context.Context,
	workerCount int,
	opts AggregationOptions,
	transformedCh <-chan models.Record,
	resultCh chan<- *AggregationResult,
) {
	defer close(resultCh)

	if workerCount < 1 {
		workerCount = 1
	}

	// 1. collect all records
	var allRecords []models.Record
collect:
	for {
		select {
		case <-ctx.Done():
			return
		case record, ok := <-transformedCh:
			if !ok {
				break collect // channel closed: all records received
			}
			allRecords = append(allRecords, record)
		}
	}

	if len(allRecords) == 0 {
		resultCh <- models.NewAggregationResult()
		return
	}

	// 2. partition records across workers (fan-out)
	partialCh := make(chan *partialAgg, workerCount)
	chunkSize := (len(allRecords) + workerCount - 1) / workerCount

	var wg sync.WaitGroup
	for start := 0; start < len(allRecords); start += chunkSize {
		end := min(start+chunkSize, len(allRecords))

		wg.Add(1)
		go func(chunk []models.Record) {
			defer wg.Done()
			partialCh <- aggregateRecords(chunk, opts)
		}(allRecords[start:end])
	}

	// close partialCh when all workers finish
	go func() {
		wg.Wait()
		close(partialCh)
	}()

	// 3. merge partial results (fan-in)
	var partials []*partialAgg
	for p := range partialCh {
		partials = append(partials, p)
	}

	resultCh <- mergePartials(partials)
}
