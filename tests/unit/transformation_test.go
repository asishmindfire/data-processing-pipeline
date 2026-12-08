package unit

import (
	"testing"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/stretchr/testify/assert"
)

func TestTransform_NumericConversion(t *testing.T) {
	record := models.Record{Raw: map[string]string{"age": "42", "height": "65.78"}}
	result := pipeline.TransformRecord(record)
	assert.Equal(t, float64(42), result.Fields["age"])
	assert.Equal(t, 65.78, result.Fields["height"])
}

func TestTransform_DateConversion(t *testing.T) {
	record := models.Record{Raw: map[string]string{"date": "2024-01-15"}}
	result := pipeline.TransformRecord(record)
	_, ok := result.Fields["date"].(time.Time)
	assert.True(t, ok, "date should be converted to time.Time")
}

func TestTransform_KeyNormalization(t *testing.T) {
	record := models.Record{Raw: map[string]string{" Name ": "  John  "}}
	result := pipeline.TransformRecord(record)
	assert.Equal(t, "John", result.Fields["name"], "key lowercased+trimmed, value trimmed")
}

func TestTransform_FieldEnrichment(t *testing.T) {
	record := models.Record{Raw: map[string]string{"name": "john"}}
	result := pipeline.TransformRecord(record)
	assert.Equal(t, "JOHN", result.Fields["name_upper"])
}

func TestTransform_DefaultRenaming(t *testing.T) {
	record := models.Record{Raw: map[string]string{"salary": "50000"}}
	result := pipeline.TransformRecord(record)

	_, hasSalary := result.Fields["salary"]
	assert.False(t, hasSalary, "salary field should be removed")
	assert.Equal(t, float64(50000), result.Fields["annual_income"])
}

func TestTransform_RulesFromSpec(t *testing.T) {
	record := models.Record{Raw: map[string]string{"Height(Inches)": "65.78", "salary": "100"}}
	rules := map[string]string{"Height(Inches)": "height_in"}

	result := pipeline.TransformRecordWithRules(record, rules)

	assert.Equal(t, 65.78, result.Fields["height_in"], "rule keys match normalised field names")
	_, hasOld := result.Fields["height(inches)"]
	assert.False(t, hasOld)
	// custom rules replace the defaults, so salary is NOT renamed
	assert.Equal(t, float64(100), result.Fields["salary"])
}
