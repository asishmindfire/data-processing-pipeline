package api

import "github.com/gorilla/mux"

// NewRouter registers all API routes under /api/v1 and applies
// logging, panic recovery, and JSON content-type middleware globally.
func NewRouter(h *Handler) *mux.Router {
	r := mux.NewRouter()

	api := r.PathPrefix("/api/v1").Subrouter()

	// apply middleware to all routes
	api.Use(LoggingMiddleware)
	api.Use(RecoveryMiddleware)
	api.Use(JSONMiddleware)

	// pipeline job endpoints
	api.HandleFunc("/pipelines", h.CreatePipeline).Methods("POST")
	api.HandleFunc("/pipelines", h.ListPipelines).Methods("GET")
	api.HandleFunc("/pipelines/{id}", h.GetPipeline).Methods("GET")
	api.HandleFunc("/pipelines/{id}/progress", h.GetProgress).Methods("GET")
	api.HandleFunc("/pipelines/{id}/results", h.GetResults).Methods("GET")
	api.HandleFunc("/pipelines/{id}/errors", h.GetErrors).Methods("GET")
	api.HandleFunc("/pipelines/{id}/cancel", h.CancelPipeline).Methods("PATCH")
	api.HandleFunc("/pipelines/{id}", h.DeletePipeline).Methods("DELETE")

	return r
}
