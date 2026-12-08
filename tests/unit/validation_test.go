package unit

import (
	"testing"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		"id": "1", "name": "John", "age": "25", "salary": "50000", "date": "2024-01-15",
	})
	assert.NoError(t, pipeline.ValidateRecord(record))
}

// missing required field should fail
func TestValidation_MissingName(t *testing.T) {
	record := makeRecord(map[string]string{"id": "1", "age": "25"})
	err := pipeline.ValidateRecord(record)
	require.Error(t, err) // require: stop here if nil, instead of panicking below
	assert.Contains(t, err.Error(), "missing required field: name")
}

// present-but-empty required field should also fail (sample.csv row 96)
func TestValidation_EmptyName(t *testing.T) {
	record := makeRecord(map[string]string{"id": "96", "name": "", "age": "25"})
	err := pipeline.ValidateRecord(record)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing required field: name")
}

func TestValidation_MissingID(t *testing.T) {
	record := makeRecord(map[string]string{"name": "John"})
	err := pipeline.ValidateRecord(record)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing required field: id")
}

// non-numeric age should fail type check
func TestValidation_NonNumericAge(t *testing.T) {
	record := makeRecord(map[string]string{"id": "1", "name": "John", "age": "abc"})
	err := pipeline.ValidateRecord(record)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be numeric")
}

// age out of range should fail (both ends)
func TestValidation_AgeOutOfRange(t *testing.T) {
	for _, age := range []string{"-5", "900"} {
		record := makeRecord(map[string]string{"id": "1", "name": "John", "age": age})
		err := pipeline.ValidateRecord(record)
		require.Error(t, err, "age %s", age)
		assert.Contains(t, err.Error(), "out of range")
	}
}

func TestValidation_NonNumericSalary(t *testing.T) {
	record := makeRecord(map[string]string{"id": "1", "name": "John", "salary": "lots"})
	err := pipeline.ValidateRecord(record)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "'salary' must be numeric")
}

// invalid date format should fail
func TestValidation_InvalidDateFormat(t *testing.T) {
	record := makeRecord(map[string]string{"id": "1", "name": "John", "date": "15-01-2024"})
	err := pipeline.ValidateRecord(record)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid format")
}

func TestValidation_EmptyRecord(t *testing.T) {
	err := pipeline.ValidateRecord(makeRecord(map[string]string{}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty record")
}

// hw_200.csv schema: numeric Index/Height/Weight
func TestValidation_HeightWeightSchema(t *testing.T) {
	ok := makeRecord(map[string]string{"Index": "1", "Height(Inches)": "65.78", "Weight(Pounds)": "112.99"})
	assert.NoError(t, pipeline.ValidateRecord(ok))

	bad := makeRecord(map[string]string{"Index": "2", "Height(Inches)": "tall", "Weight(Pounds)": "112.99"})
	err := pipeline.ValidateRecord(bad)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "'Height(Inches)' must be numeric")
}

// records from other APIs (no person/hw fields) pass through
func TestValidation_PassthroughSchema(t *testing.T) {
	post := makeRecord(map[string]string{"userId": "1", "id": "1", "title": "hello", "body": "world"})
	assert.NoError(t, pipeline.ValidateRecord(post))
}

func TestJobSpec_Validate(t *testing.T) {
	good := models.JobSpec{
		Sources:       []models.InputSource{{Type: "csv", URL: "http://x/a.csv"}},
		ExportTargets: []models.ExportTarget{{Type: "json", Path: "out.json"}, {Type: "db"}},
	}
	assert.NoError(t, good.Validate())

	cases := map[string]struct {
		spec    models.JobSpec
		wantErr string
	}{
		"no sources": {models.JobSpec{}, "at least one source"},
		"bad source type": {models.JobSpec{
			Sources: []models.InputSource{{Type: "xml", URL: "http://x"}}}, "sources[0].type"},
		"missing url": {models.JobSpec{
			Sources: []models.InputSource{{Type: "csv"}}}, "sources[0].url"},
		"bad export type": {models.JobSpec{
			Sources:       good.Sources,
			ExportTargets: []models.ExportTarget{{Type: "s3", Path: "x"}}}, "export_targets[0].type"},
		"file export without path": {models.JobSpec{
			Sources:       good.Sources,
			ExportTargets: []models.ExportTarget{{Type: "csv"}}}, "export_targets[0].path"},
		"negative workers": {models.JobSpec{
			Sources: good.Sources, ValidationWorkers: -1}, "negative"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := tc.spec.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
