package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

// Defaults are applied to a job spec when the client leaves a value out.
type Defaults struct {
	ValidationWorkers int
	TransformWorkers  int
}

type Handler struct {
	jobStore   *store.JobStore
	errorStore *store.ErrorStore
	engine     *pipeline.Engine
	defaults   Defaults
	cancels    map[string]context.CancelFunc // jobID → cancel function (running jobs only)
	mu         sync.Mutex                    // protects cancels
}

func NewHandler(jobStore *store.JobStore, errorStore *store.ErrorStore, engine *pipeline.Engine, defaults Defaults) *Handler {
	if defaults.ValidationWorkers < 1 {
		defaults.ValidationWorkers = 5
	}
	if defaults.TransformWorkers < 1 {
		defaults.TransformWorkers = 5
	}
	return &Handler{
		jobStore:   jobStore,
		errorStore: errorStore,
		engine:     engine,
		defaults:   defaults,
		cancels:    make(map[string]context.CancelFunc),
	}
}

// ErrorResponse is the body of every 4xx/5xx response.
type ErrorResponse struct {
	Error string `json:"error" example:"job not found"`
}

// MessageResponse is returned by actions such as cancel.
type MessageResponse struct {
	JobID   string `json:"job_id"`
	Message string `json:"message" example:"cancellation requested"`
}

// ProgressResponse is returned by GET /pipelines/{id}/progress.
// Embedding models.Metrics puts all metric fields at the top level of the JSON.
type ProgressResponse struct {
	JobID  string           `json:"job_id"`
	Status models.JobStatus `json:"status"`
	models.Metrics
}

// ResultsResponse is returned by GET /pipelines/{id}/results.
type ResultsResponse struct {
	JobID         string                    `json:"job_id"`
	Status        models.JobStatus          `json:"status"`
	Result        *models.AggregationResult `json:"result"`
	ExportTargets []models.ExportTarget     `json:"export_targets"`
}

// writeJSON writes v as JSON with the given status code.
func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// writeError writes {"error": msg}. (http.Error would switch the
// Content-Type to text/plain, which confuses API clients.)
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, ErrorResponse{Error: msg})
}

// CreatePipeline creates a new pipeline job.
// @Summary      Create pipeline job
// @Description  Accepts a job spec (sources, transformation rules, aggregation config, export targets, worker counts, timeout), creates a job, and starts the pipeline in the background. Returns immediately with status "pending".
// @Tags         pipelines
// @Accept       json
// @Produce      json
// @Param        spec  body      models.JobSpec  true  "Job specification"
// @Success      201   {object}  models.Job
// @Failure      400   {object}  ErrorResponse  "invalid request body or spec"
// @Failure      500   {object}  ErrorResponse  "failed to save job"
// @Router       /api/v1/pipelines [post]
func (h *Handler) CreatePipeline(w http.ResponseWriter, r *http.Request) {
	var spec models.JobSpec
	if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	// debug: show the received spec in the server log
	b, _ := json.MarshalIndent(spec, "", "  ")
	log.Println("===> spec:\n" + string(b))

	// reject specs that can never work, before creating a job
	if err := spec.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// apply defaults for values the client left out
	if spec.ValidationWorkers == 0 {
		spec.ValidationWorkers = h.defaults.ValidationWorkers
	}
	if spec.TransformWorkers == 0 {
		spec.TransformWorkers = h.defaults.TransformWorkers
	}

	now := time.Now()
	job := &models.Job{
		ID:        uuid.New().String(),
		Spec:      spec,
		Status:    models.StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := h.jobStore.Save(job); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to save job")
		return
	}

	// create cancellable context and remember its cancel func
	ctx, cancel := context.WithCancel(context.Background())
	h.mu.Lock()
	h.cancels[job.ID] = cancel
	h.mu.Unlock()

	// run pipeline in a background goroutine; when it finishes, forget the
	// cancel func so finished jobs can't be "cancelled" and the map doesn't grow
	go func() {
		defer cancel()
		h.engine.Run(ctx, job)

		h.mu.Lock()
		delete(h.cancels, job.ID)
		h.mu.Unlock()
	}()

	// job is our own local copy (the store keeps its own), so encoding it is safe
	writeJSON(w, http.StatusCreated, job)
}

// ListPipelines returns all pipeline jobs.
// @Summary      List all pipeline jobs
// @Description  Returns all jobs (newest first) with their current status and metadata.
// @Tags         pipelines
// @Produce      json
// @Success      200  {array}  models.Job
// @Router       /api/v1/pipelines [get]
func (h *Handler) ListPipelines(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.jobStore.List())
}

// GetPipeline returns full details of a single pipeline job.
// @Summary      Get pipeline job
// @Description  Returns the full job object including spec, status, metrics, result and timestamps.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  models.Job
// @Failure      404  {object}  ErrorResponse  "job not found"
// @Router       /api/v1/pipelines/{id} [get]
func (h *Handler) GetPipeline(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, job)
}

// GetProgress returns live metrics for a pipeline job.
// @Summary      Get pipeline progress
// @Description  Returns status, ingested/processed/error/pending counts, percent complete, records/sec, stage latencies, start time and (if finished) end time.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  ProgressResponse
// @Failure      404  {object}  ErrorResponse  "job not found"
// @Router       /api/v1/pipelines/{id}/progress [get]
func (h *Handler) GetProgress(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}

	resp := ProgressResponse{JobID: job.ID, Status: job.Status}
	if job.Metrics != nil {
		resp.Metrics = job.Metrics.Clone()
	}
	writeJSON(w, http.StatusOK, resp)
}

// GetResults returns the aggregation results for a completed pipeline job.
// @Summary      Get pipeline results
// @Description  Returns the aggregated result (count, sum, avg, min, max, group_by) and the export targets it was written to.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  ResultsResponse
// @Failure      404  {object}  ErrorResponse  "job not found"
// @Failure      409  {object}  ErrorResponse  "job not completed yet"
// @Router       /api/v1/pipelines/{id}/results [get]
func (h *Handler) GetResults(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}
	if job.Status != models.StatusCompleted {
		writeError(w, http.StatusConflict, "job is "+string(job.Status)+", results are available once it is completed")
		return
	}
	writeJSON(w, http.StatusOK, ResultsResponse{
		JobID:         job.ID,
		Status:        job.Status,
		Result:        job.Result,
		ExportTargets: job.Spec.ExportTargets,
	})
}

// GetErrors returns all failed records for a pipeline job.
// @Summary      Get pipeline errors
// @Description  Returns records that failed validation plus stage-level errors (ingestion, export, timeout), each with stage name, message, raw record and timestamp.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {array}   models.PipelineError
// @Failure      404  {object}  ErrorResponse  "job not found"
// @Router       /api/v1/pipelines/{id}/errors [get]
func (h *Handler) GetErrors(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}

	errs, err := h.errorStore.GetByJobID(job.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to fetch errors")
		return
	}
	writeJSON(w, http.StatusOK, errs)
}

// CancelPipeline cancels a running pipeline job.
// @Summary      Cancel pipeline job
// @Description  Calls the job's context cancel function, which closes ctx.Done() in every pipeline goroutine so they stop gracefully. The job status becomes "cancelled" shortly after.
// @Tags         pipelines
// @Produce      json
// @Param        id   path      string  true  "Job ID"
// @Success      200  {object}  MessageResponse
// @Failure      404  {object}  ErrorResponse  "job not found"
// @Failure      409  {object}  ErrorResponse  "job already finished"
// @Router       /api/v1/pipelines/{id}/cancel [patch]
func (h *Handler) CancelPipeline(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}

	h.mu.Lock()
	cancel, running := h.cancels[job.ID]
	h.mu.Unlock()

	if !running {
		writeError(w, http.StatusConflict, "job already finished with status "+string(job.Status))
		return
	}

	cancel() // triggers ctx.Done() in all pipeline goroutines

	writeJSON(w, http.StatusOK, MessageResponse{JobID: job.ID, Message: "cancellation requested"})
}

// DeletePipeline deletes a pipeline job and all its artifacts.
// @Summary      Delete pipeline job
// @Description  Cancels the job if it is still running, then removes it, its errors and its stored results from memory and SQLite. Exported files are left on disk.
// @Tags         pipelines
// @Produce      json
// @Param        id   path  string  true  "Job ID"
// @Success      204  "No Content"
// @Failure      404  {object}  ErrorResponse  "job not found"
// @Failure      500  {object}  ErrorResponse  "failed to delete job"
// @Router       /api/v1/pipelines/{id} [delete]
func (h *Handler) DeletePipeline(w http.ResponseWriter, r *http.Request) {
	job, ok := h.getJobByID(w, r)
	if !ok {
		return
	}

	// stop it first if it is still running
	h.mu.Lock()
	if cancel, running := h.cancels[job.ID]; running {
		cancel()
		delete(h.cancels, job.ID)
	}
	h.mu.Unlock()

	if err := h.errorStore.DeleteJob(job.ID); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to delete job errors/results")
		return
	}
	if err := h.jobStore.Delete(job.ID); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to delete job")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// getJobByID extracts the job ID from the URL and loads the job.
// It writes a 404 and returns ok=false when the job does not exist.
func (h *Handler) getJobByID(w http.ResponseWriter, r *http.Request) (*models.Job, bool) {
	id := mux.Vars(r)["id"]
	job, err := h.jobStore.Get(id)
	if err != nil {
		writeError(w, http.StatusNotFound, "job not found")
		return nil, false
	}
	return job, true
}
