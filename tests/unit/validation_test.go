package unit

import (
	"testing"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/stretchr/testify/assert"
)

func makeRecord(raw map[string]string) models.Record {
	return models.Record{
		ID:        "test-1",
		JobID:     "job-1",
		Source:    models.SourceCSV,
		Raw:       raw,
		Fields:    make(map[string]interface{}),
		CreatedAt: time.Now(),
	}
}

// valid record should pass all rules
func TestValidation_ValidRecord(t *testing.T) {
	record := makeRecord(map[string]string{
		"id":   "1",
		"name": "John",
		"age":  "25",
		"date": "2024-01-15",
	})
	err := pipeline.ValidateRecord(record)
	assert.NoError(t, err)
}

// missing required field should fail
func TestValidation_MissingName(t *testing.T) {
	record := makeRecord(map[string]string{
		"id":  "1",
		"age": "25",
	})
	err := pipeline.ValidateRecord(record)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "missing required field: name")
}

// non-numeric age should fail type check
func TestValidation_NonNumericAge(t *testing.T) {
	record := makeRecord(map[string]string{
		"id":   "1",
		"name": "John",
		"age":  "abc",
	})
	err := pipeline.ValidateRecord(record)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "must be numeric")
}

// age out of range should fail
func TestValidation_AgeOutOfRange(t *testing.T) {
	record := makeRecord(map[string]string{
		"id":   "1",
		"name": "John",
		"age":  "-5",
	})
	err := pipeline.ValidateRecord(record)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "out of range")
}

// invalid date format should fail
func TestValidation_InvalidDateFormat(t *testing.T) {
	record := makeRecord(map[string]string{
		"id":   "1",
		"name": "John",
		"date": "15-01-2024",
	})
	err := pipeline.ValidateRecord(record)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid format")
}
