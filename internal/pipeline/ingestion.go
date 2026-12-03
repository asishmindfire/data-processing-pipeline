package pipeline

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// ReadCSV reads a CSV file from a URL and sends records to out channel
func ReadCSV(ctx context.Context, jobID string, url string, out chan<- models.Record) error {
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("csv fetch failed: %w", err)
	}
	defer resp.Body.Close()

	reader := csv.NewReader(resp.Body)

	// read header row first
	headers, err := reader.Read()
	if err != nil {
		return fmt.Errorf("csv header read failed: %w", err)
	}

	for {
		// stop if job was cancelled
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		row, err := reader.Read()
		if err != nil {
			break // end of file
		}

		// map headers to values
		raw := make(map[string]string)
		for i, header := range headers {
			if i < len(row) {
				raw[header] = row[i]
			}
		}

		out <- models.Record{
			ID:        fmt.Sprintf("%s-%d", jobID, time.Now().UnixNano()),
			JobID:     jobID,
			Source:    models.SourceCSV,
			Raw:       raw,
			Fields:    make(map[string]interface{}),
			CreatedAt: time.Now(),
		}
	}
	return nil
}

// ReadJSON reads a JSON array from a URL and sends records to out channel
func ReadJSON(ctx context.Context, jobID string, url string, out chan<- models.Record) error {
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("json fetch failed: %w", err)
	}
	defer resp.Body.Close()

	var items []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&items); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	for _, item := range items {
		// stop if job was cancelled
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// convert all values to strings for Raw field
		raw := make(map[string]string)
		for k, v := range item {
			raw[k] = fmt.Sprintf("%v", v)
		}

		out <- models.Record{
			ID:        fmt.Sprintf("%s-%d", jobID, time.Now().UnixNano()),
			JobID:     jobID,
			Source:    models.SourceJSON,
			Raw:       raw,
			Fields:    item,
			CreatedAt: time.Now(),
		}
	}
	return nil
}

// ReadAPI reads from a REST API endpoint and handles both array and object responses.
// Supports: top-level arrays (JSONPlaceholder, CoinGecko), nested arrays (RandomUser),
// and single objects (Open-Meteo).
func ReadAPI(ctx context.Context, jobID string, endpoint string, out chan<- models.Record) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("api request failed: %w", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("api call failed: %w", err)
	}
	defer resp.Body.Close()

	// decode into raw interface{} first to handle both arrays and objects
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

	for _, item := range items {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		rawFields := make(map[string]string)
		for k, v := range item {
			rawFields[k] = fmt.Sprintf("%v", v)
		}

		out <- models.Record{
			ID:        fmt.Sprintf("%s-%d", jobID, time.Now().UnixNano()),
			JobID:     jobID,
			Source:    models.SourceAPI,
			Raw:       rawFields,
			Fields:    item,
			CreatedAt: time.Now(),
		}
	}
	return nil
}

// RunIngestion launches one goroutine per source and fans out into recordsCh
func RunIngestion(ctx context.Context, jobID string, sources []models.InputSource, recordsCh chan<- models.Record) error {
	var wg sync.WaitGroup
	errs := make(chan error, len(sources)) // collect errors from all goroutines

	for _, source := range sources {
		wg.Add(1)
		go func(src models.InputSource) {
			defer wg.Done()

			var err error
			switch src.Type {
			case string(models.SourceCSV):
				err = ReadCSV(ctx, jobID, src.URL, recordsCh)
			case string(models.SourceJSON):
				err = ReadJSON(ctx, jobID, src.URL, recordsCh)
			case string(models.SourceAPI):
				err = ReadAPI(ctx, jobID, src.URL, recordsCh)
			default:
				err = fmt.Errorf("unknown source type: %s", src.Type)
			}

			if err != nil {
				errs <- err
			}
		}(source)
	}

	// close recordsCh when ALL goroutines finish
	go func() {
		wg.Wait()
		close(recordsCh)
		close(errs)
	}()

	// return first error if any
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
