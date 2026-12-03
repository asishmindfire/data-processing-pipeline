package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
)

// JobStore is a write-through cache for pipeline jobs.
// Reads are served from an in-memory map for O(1) access.
// Every write is persisted to SQLite for durability across restarts.
// Concurrent access is protected by a sync.RWMutex.
type JobStore struct {
	mu   sync.RWMutex           // protects the in-memory map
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

// Save writes a job to both memory and DB
func (s *JobStore) Save(job *models.Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.jobs[job.ID] = job

	spec, err := json.Marshal(job.Spec)
	if err != nil {
		return fmt.Errorf("marshal spec: %w", err)
	}

	_, err = s.db.Exec(
		`INSERT OR REPLACE INTO jobs (id, status, spec, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?)`,
		job.ID, string(job.Status), string(spec),
		job.CreatedAt, time.Now(),
	)
	return err
}

// Get retrieves a job by ID (from memory first)
func (s *JobStore) Get(id string) (*models.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if job, ok := s.jobs[id]; ok {
		return job, nil
	}
	return nil, fmt.Errorf("job not found: %s", id)
}

// Update changes job status and progress in memory and DB
func (s *JobStore) Update(job *models.Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.jobs[job.ID] = job

	_, err := s.db.Exec(
		`UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?`,
		string(job.Status), time.Now(), job.ID,
	)
	return err
}

// List returns all jobs from memory
func (s *JobStore) List() []*models.Job {
	s.mu.RLock()
	defer s.mu.RUnlock()

	list := make([]*models.Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		list = append(list, job)
	}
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
