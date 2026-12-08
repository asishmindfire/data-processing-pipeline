package pipeline

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// httpClient is shared by all readers. The timeout stops a slow or hanging
// server from blocking a job forever (in addition to the job's own context).
var httpClient = &http.Client{Timeout: 60 * time.Second}

// recordSeq makes record IDs unique even when two records are created
// in the same nanosecond by different goroutines.
var recordSeq atomic.Int64

func newRecordID(jobID string) string {
	return fmt.Sprintf("%s-%d", jobID, recordSeq.Add(1))
}

// fetch performs a GET request that is cancelled when ctx is cancelled,
// and turns non-2xx responses into errors (so a 404 HTML page is never
// parsed as data).
func fetch(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		resp.Body.Close()
		return nil, fmt.Errorf("unexpected HTTP status %s from %s", resp.Status, url)
	}
	return resp, nil
}

// send pushes a record to out, but gives up if the job is cancelled.
// Without this, a reader could block forever on a full channel after
// the downstream workers have stopped.
func send(ctx context.Context, out chan<- models.Record, r models.Record) error {
	select {
	case out <- r:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// cleanHeader trims spaces and stray quotes from a CSV header cell.
// Needed for real-world files like hw_200.csv, whose header is
// `"Index", Height(Inches)", "Weight(Pounds)"` (one opening quote is missing).
func cleanHeader(h string) string {
	h = strings.TrimPrefix(h, "\xef\xbb\xbf") // UTF-8 byte-order mark some editors add
	return strings.Trim(h, " \t\"'")
}

// ReadCSV streams a CSV file from a URL row by row and sends records to out.
func ReadCSV(ctx context.Context, jobID string, url string, out chan<- models.Record) error {
	resp, err := fetch(ctx, url)
	if err != nil {
		return fmt.Errorf("csv fetch failed: %w", err)
	}
	defer resp.Body.Close()

	reader := csv.NewReader(resp.Body)
	reader.LazyQuotes = true       // tolerate badly quoted fields
	reader.TrimLeadingSpace = true // "1, 65.78" -> "65.78"
	reader.FieldsPerRecord = -1    // allow rows with missing/extra columns

	// read header row first
	headers, err := reader.Read()
	if err != nil {
		return fmt.Errorf("csv header read failed: %w", err)
	}
	for i := range headers {
		headers[i] = cleanHeader(headers[i])
	}

	for {
		// stop if job was cancelled
		if ctx.Err() != nil {
			return ctx.Err()
		}

		row, err := reader.Read()
		if err == io.EOF {
			return nil // end of file
		}
		if err != nil {
			return fmt.Errorf("csv row read failed: %w", err)
		}

		// map headers to values
		raw := make(map[string]string, len(headers))
		for i, header := range headers {
			if i < len(row) {
				raw[header] = strings.TrimSpace(row[i])
			}
		}

		if err := send(ctx, out, models.Record{
			ID:        newRecordID(jobID),
			JobID:     jobID,
			Source:    models.SourceCSV,
			Raw:       raw,
			Fields:    make(map[string]interface{}),
			CreatedAt: time.Now(),
		}); err != nil {
			return err
		}
	}
}

// ReadJSON reads a JSON array from a URL and sends records to out.
func ReadJSON(ctx context.Context, jobID string, url string, out chan<- models.Record) error {
	resp, err := fetch(ctx, url)
	if err != nil {
		return fmt.Errorf("json fetch failed: %w", err)
	}
	defer resp.Body.Close()

	var items []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&items); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	return sendItems(ctx, jobID, models.SourceJSON, items, out)
}

// ReadAPI reads from a REST API endpoint and handles both array and object responses.
// Supports: top-level arrays (JSONPlaceholder, CoinGecko), nested arrays (RandomUser),
// and single objects (Open-Meteo).
func ReadAPI(ctx context.Context, jobID string, endpoint string, out chan<- models.Record) error {
	resp, err := fetch(ctx, endpoint)
	if err != nil {
		return fmt.Errorf("api call failed: %w", err)
	}
	defer resp.Body.Close()

	// decode into interface{} first to handle both arrays and objects
	var raw interface{}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return fmt.Errorf("api decode failed: %w", err)
	}

	// extract records depending on response shape
	var items []map[string]interface{}
	switch v := raw.(type) {
	case []interface{}:
		// top-level array: [{...}, {...}] e.g. JSONPlaceholder, CoinGecko
		for _, item := range v {
			if m, ok := item.(map[string]interface{}); ok {
				items = append(items, m)
			}
		}
	case map[string]interface{}:
		// top-level object: look for first array field e.g. RandomUser → "results"
		for _, val := range v {
			if arr, ok := val.([]interface{}); ok {
				for _, item := range arr {
					if m, ok := item.(map[string]interface{}); ok {
						items = append(items, m)
					}
				}
				break // use first array field found
			}
		}
		// if no array found (e.g. Open-Meteo single object), treat whole object as one record
		if len(items) == 0 {
			items = append(items, v)
		}
	}

	return sendItems(ctx, jobID, models.SourceAPI, items, out)
}

// sendItems flattens each JSON object and sends it as a record.
func sendItems(ctx context.Context, jobID string, source models.SourceType, items []map[string]interface{}, out chan<- models.Record) error {
	for _, item := range items {
		raw := make(map[string]string)
		flatten("", item, raw)

		if err := send(ctx, out, models.Record{
			ID:        newRecordID(jobID),
			JobID:     jobID,
			Source:    source,
			Raw:       raw,
			Fields:    make(map[string]interface{}),
			CreatedAt: time.Now(),
		}); err != nil {
			return err
		}
	}
	return nil
}

// flatten turns nested JSON objects into dotted keys so nested numbers
// can be validated and aggregated, e.g.
//
//	{"current_weather": {"temperature": 21.5}} -> "current_weather.temperature": "21.5"
//
// Arrays are kept as a single string value.
func flatten(prefix string, value interface{}, out map[string]string) {
	switch v := value.(type) {
	case map[string]interface{}:
		for k, child := range v {
			key := k
			if prefix != "" {
				key = prefix + "." + k
			}
			flatten(key, child, out)
		}
	case nil:
		out[prefix] = ""
	case float64:
		// 'f' avoids scientific notation (1e+06), so the value parses back cleanly
		out[prefix] = strconv.FormatFloat(v, 'f', -1, 64)
	default:
		out[prefix] = fmt.Sprintf("%v", v)
	}
}

// RunIngestion launches one goroutine per source (fan-out) that all write
// into recordsCh (fan-in). It blocks until every source is finished, then
// closes recordsCh so the validation stage knows no more records are coming.
//
// It returns all source errors joined together (nil if every source worked).
// Cancellation is not reported as an error: the engine handles that itself.
func RunIngestion(ctx context.Context, jobID string, sources []models.InputSource, recordsCh chan<- models.Record) error {
	defer close(recordsCh)

	var wg sync.WaitGroup
	errs := make([]error, len(sources)) // one slot per source: no locking needed

	for i, source := range sources {
		wg.Add(1)
		go func(i int, src models.InputSource) {
			defer wg.Done()

			var err error
			switch models.SourceType(src.Type) {
			case models.SourceCSV:
				err = ReadCSV(ctx, jobID, src.URL, recordsCh)
			case models.SourceJSON:
				err = ReadJSON(ctx, jobID, src.URL, recordsCh)
			case models.SourceAPI:
				err = ReadAPI(ctx, jobID, src.URL, recordsCh)
			default:
				err = fmt.Errorf("unknown source type: %s", src.Type)
			}

			if err != nil && ctx.Err() == nil {
				errs[i] = fmt.Errorf("source %d (%s %s): %w", i, src.Type, src.URL, err)
			}
		}(i, source)
	}

	wg.Wait()
	return errors.Join(errs...) // nil when all entries are nil
}
