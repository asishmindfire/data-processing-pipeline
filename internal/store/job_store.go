package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// JobStore is a write-through cache for pipeline jobs.
// Reads are served from an in-memory map for O(1) access.
// Status changes are persisted to SQLite for durability across restarts.
//
// Concurrency: the pipeline goroutine updates a job while API handlers read it.
// To avoid data races, the store never hands out its internal pointer:
// Get/List return copies, and all changes go through Update/SetMetrics,
// which hold the lock while modifying the stored job.
type JobStore struct {
	mu   sync.RWMutex           // protects the in-memory map and the jobs in it
	jobs map[string]*models.Job // in-memory cache
	db   *sql.DB                // SQLite connection
}

// NewJobStore creates a JobStore backed by the given SQLite database.
func NewJobStore(db *sql.DB) *JobStore {
	return &JobStore{
		jobs: make(map[string]*models.Job),
		db:   db,
	}
}

// Save stores a copy of a new job in memory and in the DB.
func (s *JobStore) Save(job *models.Job) error {
	spec, err := json.Marshal(job.Spec)
	if err != nil {
		return fmt.Errorf("marshal spec: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	c := *job // copy: the caller can keep using its own job value safely
	s.jobs[job.ID] = &c

	_, err = s.db.Exec(
		`INSERT OR REPLACE INTO jobs (id, status, spec, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?)`,
		job.ID, string(job.Status), string(spec),
		job.CreatedAt, time.Now(),
	)
	return err
}

// Get returns a copy of the job, safe to read or encode without locking.
func (s *JobStore) Get(id string) (*models.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	job, ok := s.jobs[id]
	if !ok {
		return nil, fmt.Errorf("job not found: %s", id)
	}
	c := *job
	return &c, nil
}

// Update applies fn to the stored job while holding the lock,
// then persists the status to the DB.
//
// Example:
//
//	store.Update(id, func(j *models.Job) { j.Status = models.StatusRunning })
func (s *JobStore) Update(id string, fn func(job *models.Job)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[id]
	if !ok {
		return fmt.Errorf("job not found: %s", id)
	}
	fn(job)
	job.UpdatedAt = time.Now()

	_, err := s.db.Exec(
		`UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?`,
		string(job.Status), job.UpdatedAt, job.ID,
	)
	return err
}

// SetMetrics replaces the job's metrics with a new snapshot (memory only).
// It is called on every progress event, so it deliberately skips the DB.
// The snapshot is never modified after this, so readers can share it.
func (s *JobStore) SetMetrics(id string, m models.Metrics) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if job, ok := s.jobs[id]; ok {
		job.Metrics = &m
	}
}

// List returns copies of all jobs, newest first.
func (s *JobStore) List() []*models.Job {
	s.mu.RLock()
	defer s.mu.RUnlock()

	list := make([]*models.Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		c := *job
		list = append(list, &c)
	}
	// newest first, so the latest job is at the top in Swagger
	sort.Slice(list, func(i, j int) bool {
		return list[i].CreatedAt.After(list[j].CreatedAt)
	})
	return list
}

// Delete removes a job from memory and DB
func (s *JobStore) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.jobs, id)

	_, err := s.db.Exec(`DELETE FROM jobs WHERE id = ?`, id)
	return err
}
