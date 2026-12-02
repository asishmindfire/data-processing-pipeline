package api

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

type Handler struct {
	jobStore   *store.JobStore
	errorStore *store.ErrorStore
	engine     *pipeline.Engine
	cancels    map[string]context.CancelFunc // jobID → cancel function
	mu         sync.Mutex
}

func NewHandler(jobStore *store.JobStore, errorStore *store.ErrorStore, engine *pipeline.Engine) *Handler {
	return &Handler{
		jobStore:   jobStore,
		errorStore: errorStore,
		engine:     engine,
		cancels:    make(map[string]context.CancelFunc),
	}
}

// POST /api/v1/pipelines
func (h *Handler) CreatePipeline(w http.ResponseWriter, r *http.Request) {
	var spec models.JobSpec
	if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}

	// set default worker counts if not provided
	if spec.ValidationWorkers == 0 {
		spec.ValidationWorkers = 5
	}
	if spec.TransformWorkers == 0 {
		spec.TransformWorkers = 5
	}

	job := &models.Job{
		ID:        uuid.New().String(),
		Spec:      spec,
		Status:    models.StatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	if err := h.jobStore.Save(job); err != nil {
		http.Error(w, `{"error":"failed to save job"}`, http.StatusInternalServerError)
		return
	}

	// create cancellable context and store cancel func
	ctx, cancel := context.WithCancel(context.Background())
	h.mu.Lock()
	h.cancels[job.ID] = cancel
	h.mu.Unlock()

	// run pipeline in background goroutine
	go h.engine.Run(ctx, job)

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(job)
}

// GET /api/v1/pipelines
func (h *Handler) ListPipelines(w http.ResponseWriter, r *http.Request) {
	jobs := h.jobStore.List()
	json.NewEncoder(w).Encode(jobs)
}

// GET /api/v1/pipelines/:id
func (h *Handler) GetPipeline(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}
	json.NewEncoder(w).Encode(job)
}

// GET /api/v1/pipelines/:id/progress
func (h *Handler) GetProgress(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}
	if job.Metrics == nil {
		json.NewEncoder(w).Encode(models.Metrics{})
		return
	}
	json.NewEncoder(w).Encode(job.Metrics)
}

// GET /api/v1/pipelines/:id/results
func (h *Handler) GetResults(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}
	if job.Status != models.StatusCompleted {
		http.Error(w, `{"error":"job not completed yet"}`, http.StatusConflict)
		return
	}
	json.NewEncoder(w).Encode(map[string]string{
		"job_id":  job.ID,
		"message": "results saved to export targets configured in job spec",
	})
}

// GET /api/v1/pipelines/:id/errors
func (h *Handler) GetErrors(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	errors, err := h.errorStore.GetByJobID(id)
	if err != nil {
		http.Error(w, `{"error":"failed to fetch errors"}`, http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(errors)
}

// PATCH /api/v1/pipelines/:id/cancel
func (h *Handler) CancelPipeline(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	h.mu.Lock()
	cancel, exists := h.cancels[id]
	h.mu.Unlock()

	if !exists {
		http.Error(w, `{"error":"job not found or already finished"}`, http.StatusNotFound)
		return
	}

	cancel() // triggers ctx.Done() in all pipeline goroutines

	json.NewEncoder(w).Encode(map[string]string{
		"job_id":  id,
		"message": "cancellation requested",
	})
}

// DELETE /api/v1/pipelines/:id
func (h *Handler) DeletePipeline(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id := vars["id"]

	if err := h.jobStore.Delete(id); err != nil {
		http.Error(w, `{"error":"failed to delete job"}`, http.StatusInternalServerError)
		return
	}

	h.mu.Lock()
	delete(h.cancels, id)
	h.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
}

// helper — extracts job by ID from URL, writes 404 if not found
func (h *Handler) getJobByID(w http.ResponseWriter, r *http.Request) (*models.Job, bool) {
	vars := mux.Vars(r)
	job, err := h.jobStore.Get(vars["id"])
	if err != nil {
		http.Error(w, `{"error":"job not found"}`, http.StatusNotFound)
		return nil, false
	}
	return job, true
}
