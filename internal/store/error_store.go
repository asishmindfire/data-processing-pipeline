package store

import (
	"database/sql"
	"sync"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// ErrorStore is an append-only log of pipeline errors grouped by job ID.
// Errors are immutable once written — they are never edited or deleted.
// In-memory map provides fast lookups; SQLite persists errors across restarts.
type ErrorStore struct {
	mu     sync.RWMutex
	errors map[string][]*models.PipelineError // jobID → list of errors
	db     *sql.DB
}

// NewErrorStore creates an ErrorStore backed by the given SQLite database.
func NewErrorStore(db *sql.DB) *ErrorStore {
	return &ErrorStore{
		errors: make(map[string][]*models.PipelineError),
		db:     db,
	}
}

// Append adds a new error for a job
func (s *ErrorStore) Append(e *models.PipelineError) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	res, err := s.db.Exec(
		`INSERT INTO job_errors (job_id, stage, message, record, timestamp)
		 VALUES (?, ?, ?, ?, ?)`,
		e.JobID, e.Stage, e.Message, e.Record, e.Timestamp,
	)
	if err == nil {
		e.ID, _ = res.LastInsertId() // the id SQLite assigned to this row
	}

	// keep it in memory even if the DB write failed, so the API still shows it
	s.errors[e.JobID] = append(s.errors[e.JobID], e)
	return err
}

// GetByJobID returns all errors for a specific job
func (s *ErrorStore) GetByJobID(jobID string) ([]*models.PipelineError, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// return a copy of the slice so the caller never shares the backing
	// array that Append keeps writing to
	return append([]*models.PipelineError{}, s.errors[jobID]...), nil
}

// DeleteJob removes all errors and stored results for a job
// (memory + SQLite). Used when a job is deleted via the API.
func (s *ErrorStore) DeleteJob(jobID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.errors, jobID)

	if _, err := s.db.Exec(`DELETE FROM job_errors WHERE job_id = ?`, jobID); err != nil {
		return err
	}
	_, err := s.db.Exec(`DELETE FROM job_results WHERE job_id = ?`, jobID)
	return err
}

// Count returns total number of errors for a job
func (s *ErrorStore) Count(jobID string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.errors[jobID])
}
