package unit

import (
	"context"
	"testing"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runAggregation feeds records through RunAggregation and returns the result.
func runAggregation(t *testing.T, workers int, opts pipeline.AggregationOptions, records []map[string]interface{}) *models.AggregationResult {
	t.Helper()
	in := make(chan models.Record, len(records))
	for _, f := range records {
		in <- models.Record{Fields: f}
	}
	close(in)

	out := make(chan *models.AggregationResult, 1)
	pipeline.RunAggregation(context.Background(), workers, opts, in, out)

	result, ok := <-out
	require.True(t, ok, "a result should be sent")
	return result
}

func TestAggregation_CountSumAvgMinMax(t *testing.T) {
	records := []map[string]interface{}{
		{"age": 20.0, "city": "Pune"},
		{"age": 30.0, "city": "Delhi"},
		{"age": 40.0, "city": "Pune"},
		{"age": 50.0, "city": "Pune"},
		{"age": 60.0, "city": "Delhi"},
	}

	// 3 workers: records are split into uneven chunks, result must not change
	result := runAggregation(t, 3, pipeline.AggregationOptions{GroupBy: "city"}, records)

	assert.Equal(t, int64(5), result.Count)
	assert.Equal(t, 200.0, result.Sum["age"])
	assert.Equal(t, 40.0, result.Avg["age"])
	assert.Equal(t, 20.0, result.Min["age"])
	assert.Equal(t, 60.0, result.Max["age"])
	assert.Equal(t, map[string]int64{"Pune": 3, "Delhi": 2}, result.GroupBy)
}

func TestAggregation_OnlySelectedFields(t *testing.T) {
	records := []map[string]interface{}{
		{"age": 20.0, "id": 1.0},
		{"age": 40.0, "id": 2.0},
	}
	result := runAggregation(t, 2, pipeline.AggregationOptions{Fields: []string{"AGE"}}, records)

	assert.Equal(t, 30.0, result.Avg["age"], "field names are matched case-insensitively")
	_, hasID := result.Sum["id"]
	assert.False(t, hasID, "fields not listed in aggregation_fields are skipped")
}

// average divides by the records that HAVE the field, not by all records
func TestAggregation_AverageIgnoresRecordsWithoutField(t *testing.T) {
	records := []map[string]interface{}{
		{"age": 20.0},
		{"age": 40.0},
		{"title": "no age here"},
	}
	result := runAggregation(t, 1, pipeline.AggregationOptions{}, records)

	assert.Equal(t, int64(3), result.Count)
	assert.Equal(t, 30.0, result.Avg["age"])
}

func TestAggregation_EmptyInput(t *testing.T) {
	result := runAggregation(t, 4, pipeline.AggregationOptions{}, nil)
	assert.Equal(t, int64(0), result.Count)
	assert.NotNil(t, result.Sum, "maps are initialised so JSON shows {} not null")
}

// on cancellation nothing is sent, but the channel is closed so the
// receiver never blocks forever (this was the cause of the cancel deadlock)
func TestAggregation_CancelClosesResultChannel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	in := make(chan models.Record) // never closed: simulates upstream still running
	out := make(chan *models.AggregationResult, 1)
	pipeline.RunAggregation(ctx, 2, pipeline.AggregationOptions{}, in, out)

	_, ok := <-out
	assert.False(t, ok, "resultCh must be closed without a value")
}
