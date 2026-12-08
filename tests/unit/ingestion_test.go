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
	"github.com/stretchr/testify/require"
)

// serve returns a test server that always responds with body.
func serve(t *testing.T, body string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, body)
	}))
	t.Cleanup(server.Close)
	return server
}

// drain reads everything currently buffered in out.
func drain(out chan models.Record) []models.Record {
	close(out)
	var records []models.Record
	for r := range out {
		records = append(records, r)
	}
	return records
}

func TestReadCSV_ValidData(t *testing.T) {
	server := serve(t, "id,name,age\n1,John,25\n2,Jane,30\n")

	out := make(chan models.Record, 10)
	err := pipeline.ReadCSV(context.Background(), "job-1", server.URL, out)
	records := drain(out)

	require.NoError(t, err)
	require.Len(t, records, 2)
	assert.Equal(t, "John", records[0].Raw["name"])
	assert.NotEqual(t, records[0].ID, records[1].ID, "record IDs must be unique")
}

// hw_200.csv has a broken header: `"Index", Height(Inches)", "Weight(Pounds)"`
// and a space after every comma.
func TestReadCSV_MessyHeaderLikeHW200(t *testing.T) {
	server := serve(t, "\"Index\", Height(Inches)\", \"Weight(Pounds)\"\n1, 65.78, 112.99\n2, 71.52, 136.49\n")

	out := make(chan models.Record, 10)
	err := pipeline.ReadCSV(context.Background(), "job-1", server.URL, out)
	records := drain(out)

	require.NoError(t, err)
	require.Len(t, records, 2)
	assert.Equal(t, map[string]string{
		"Index": "1", "Height(Inches)": "65.78", "Weight(Pounds)": "112.99",
	}, records[0].Raw)
}

func TestReadCSV_HTTPErrorStatus(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()

	out := make(chan models.Record, 10)
	err := pipeline.ReadCSV(context.Background(), "job-1", server.URL, out)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")
	assert.Empty(t, drain(out), "an error page must not be parsed as data")
}

func TestReadJSON_ValidData(t *testing.T) {
	server := serve(t, `[{"id":"1","name":"John"},{"id":"2","name":"Jane"}]`)

	out := make(chan models.Record, 10)
	err := pipeline.ReadJSON(context.Background(), "job-1", server.URL, out)

	require.NoError(t, err)
	assert.Len(t, drain(out), 2)
}

// nested objects are flattened to dotted keys (e.g. Open-Meteo responses)
func TestReadAPI_SingleObjectIsFlattened(t *testing.T) {
	server := serve(t, `{"latitude":52.5,"current_weather":{"temperature":21.5,"windspeed":10}}`)

	out := make(chan models.Record, 10)
	err := pipeline.ReadAPI(context.Background(), "job-1", server.URL, out)
	records := drain(out)

	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "21.5", records[0].Raw["current_weather.temperature"])
	assert.Equal(t, "10", records[0].Raw["current_weather.windspeed"])
	assert.Equal(t, "52.5", records[0].Raw["latitude"])
}

// nested array under a key (e.g. RandomUser's "results")
func TestReadAPI_NestedArray(t *testing.T) {
	server := serve(t, `{"results":[{"id":1},{"id":2},{"id":3}],"info":{"seed":"x"}}`)

	out := make(chan models.Record, 10)
	err := pipeline.ReadAPI(context.Background(), "job-1", server.URL, out)

	require.NoError(t, err)
	assert.Len(t, drain(out), 3)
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

// a reader blocked on a full channel must stop when the job is cancelled
func TestReadCSV_CancelWhileChannelFull(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "id,name")
		for i := 0; i < 100; i++ {
			fmt.Fprintf(w, "%d,n%d\n", i, i)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan models.Record, 1) // tiny buffer, nobody reading

	done := make(chan error)
	go func() { done <- pipeline.ReadCSV(ctx, "job-1", server.URL, out) }()

	cancel()
	assert.ErrorIs(t, <-done, context.Canceled)
}
