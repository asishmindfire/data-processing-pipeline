package models

// AggregationResult holds the final computed summary of a job.
// It lives in models (not pipeline) so both the pipeline and the
// API/store layers can use it without an import cycle.
type AggregationResult struct {
	Count   int64              `json:"count"`
	Sum     map[string]float64 `json:"sum"`
	Avg     map[string]float64 `json:"avg"`
	Min     map[string]float64 `json:"min"`
	Max     map[string]float64 `json:"max"`
	GroupBy map[string]int64   `json:"group_by"`
}

// NewAggregationResult returns a result with all maps initialised,
// so it always encodes as {} instead of null.
func NewAggregationResult() *AggregationResult {
	return &AggregationResult{
		Sum:     make(map[string]float64),
		Avg:     make(map[string]float64),
		Min:     make(map[string]float64),
		Max:     make(map[string]float64),
		GroupBy: make(map[string]int64),
	}
}
