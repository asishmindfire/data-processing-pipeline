package unit

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/stretchr/testify/assert"
)

func TestReadCSV_ValidData(t *testing.T) {
	// mock HTTP server that returns CSV data
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "id,name,age")
		fmt.Fprintln(w, "1,John,25")
		fmt.Fprintln(w, "2,Jane,30")
	}))
	defer server.Close()

	out := make(chan models.Record, 10)
	err := pipeline.ReadCSV(context.Background(), "job-1", server.URL, out)
	close(out)

	assert.NoError(t, err)
	assert.Equal(t, 2, len(out))

	record := <-out
	assert.Equal(t, "John", record.Raw["name"])
}

func TestReadJSON_ValidData(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `[{"id":"1","name":"John"},{"id":"2","name":"Jane"}]`)
	}))
	defer server.Close()

	out := make(chan models.Record, 10)
	err := pipeline.ReadJSON(context.Background(), "job-1", server.URL, out)
	close(out)

	assert.NoError(t, err)
	assert.Equal(t, 2, len(out))
}

func TestReadCSV_Cancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "id,name,age")
		for i := 0; i < 1000; i++ {
			fmt.Fprintf(w, "%d,name%d,%d\n", i, i, i)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	out := make(chan models.Record, 10)
	err := pipeline.ReadCSV(ctx, "job-1", server.URL, out)

	assert.Error(t, err) // should return context cancelled error
}
