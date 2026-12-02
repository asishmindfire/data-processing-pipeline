package unit

import (
	"testing"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/stretchr/testify/assert"
)

func TestTransform_NumericConversion(t *testing.T) {
	record := models.Record{
		Raw:    map[string]string{"salary": "50000"},
		Fields: make(map[string]interface{}),
	}
	result := pipeline.TransformRecord(record)
	assert.Equal(t, float64(50000), result.Fields["salary"])
}

func TestTransform_DateConversion(t *testing.T) {
	record := models.Record{
		Raw:    map[string]string{"date": "2024-01-15"},
		Fields: make(map[string]interface{}),
	}
	result := pipeline.TransformRecord(record)
	_, ok := result.Fields["date"].(time.Time)
	assert.True(t, ok, "date should be converted to time.Time")
}

func TestTransform_KeyNormalization(t *testing.T) {
	record := models.Record{
		Raw:    map[string]string{" Name ": "John"},
		Fields: make(map[string]interface{}),
	}
	result := pipeline.TransformRecord(record)
	_, ok := result.Fields["name"]
	assert.True(t, ok, "key should be trimmed and lowercased")
}

func TestTransform_FieldEnrichment(t *testing.T) {
	record := models.Record{
		Raw:    map[string]string{"name": "john"},
		Fields: make(map[string]interface{}),
	}
	result := pipeline.TransformRecord(record)
	assert.Equal(t, "JOHN", result.Fields["name_upper"])
}

func TestTransform_FieldRenaming(t *testing.T) {
	record := models.Record{
		Raw:    map[string]string{"salary": "50000"},
		Fields: make(map[string]interface{}),
	}
	result := pipeline.TransformRecord(record)
	_, hasSalary := result.Fields["salary"]
	_, hasIncome := result.Fields["annual_income"]
	assert.False(t, hasSalary, "salary field should be removed")
	assert.True(t, hasIncome, "annual_income field should exist")
}
