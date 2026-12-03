package api

import (
	"context"
	"encoding/json"
	// "log"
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

// CreatePipeline creates a new pipeline job.
// @Summary      Create pipeline job
// @Description  Accepts a job spec (sources, transformation rules, export targets, worker counts), creates a job, and starts the pipeline in the background.
// @Tags         pipelines
// @Accept       json
// @Produce      json
// @Param        spec  body      models.JobSpec  true  "Job specification"
// @Success      201   {object}  models.Job
// @Failure      400   {object}  map[string]string  "invalid request body"
// @Failure      500   {object}  map[string]string  "failed to save job"
// @Router       /api/v1/pipelines [post]
func (h *Handler) CreatePipeline(w http.ResponseWriter, r *http.Request) {
	var spec models.JobSpec
	if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}
	// fmt.Println(`===>`, spec)
	// b, _ := json.MarshalIndent(spec, "", "  ")
	// log.Println("===> spec:\n" + string(b))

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

// ListPipelines returns all pipeline jobs.
// @Summary      List all pipeline jobs
// @Description  Returns all jobs with their current status and metadata.
// @Tags         pipelines
// @Produce      json
// @Success      200  {array}  models.Job
// @Router       /api/v1/pipelines [get]
func (h *Handler) ListPipelines(w http.ResponseWriter, r *http.Request) {
	jobs := h.jobStore.List()
	json.NewEncoder(w).Encode(jobs)
}

// GetPipeline returns full details of a single pipeline job.
// @Summary      Get pipeline job
// @Description  Returns the full job object including spec, status, and timestamps.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  models.Job
// @Failure      404  {object}  map[string]string  "job not found"
// @Router       /api/v1/pipelines/{id} [get]
func (h *Handler) GetPipeline(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}
	json.NewEncoder(w).Encode(job)
}

// GetProgress returns live metrics for a running pipeline job.
// @Summary      Get pipeline progress
// @Description  Returns processed count, error count, percent complete, records/sec rate, and stage latencies.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  models.Metrics
// @Failure      404  {object}  map[string]string  "job not found"
// @Router       /api/v1/pipelines/{id}/progress [get]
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

// GetResults returns the aggregation results for a completed pipeline job.
// @Summary      Get pipeline results
// @Description  Returns a link or confirmation that results were saved to the configured export targets (DB, CSV, JSON).
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  map[string]string
// @Failure      404  {object}  map[string]string  "job not found"
// @Failure      409  {object}  map[string]string  "job not completed yet"
// @Router       /api/v1/pipelines/{id}/results [get]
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

// GetErrors returns all failed records for a pipeline job.
// @Summary      Get pipeline errors
// @Description  Returns a list of records that failed validation or transformation, with stage name, error message, raw record, and timestamp.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {array}   models.PipelineError
// @Failure      500  {object}  map[string]string  "failed to fetch errors"
// @Router       /api/v1/pipelines/{id}/errors [get]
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

// CancelPipeline cancels a running pipeline job.
// @Summary      Cancel pipeline job
// @Description  Calls the job's context cancel function, which propagates ctx.Done() to all pipeline goroutines and stops processing gracefully.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  map[string]string
// @Failure      404  {object}  map[string]string  "job not found or already finished"
// @Router       /api/v1/pipelines/{id}/cancel [patch]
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

// DeletePipeline deletes a pipeline job and all its artifacts.
// @Summary      Delete pipeline job
// @Description  Removes the job from the in-memory store and SQLite database along with its cancel function.
// @Tags         pipelines
// @Produce      json
// @Param        id   path  string  true  "Job ID"
// @Success      204  "No Content"
// @Failure      500  {object}  map[string]string  "failed to delete job"
// @Router       /api/v1/pipelines/{id} [delete]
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
