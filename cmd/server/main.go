// @title           Data Processing Pipeline API
// @version         1.0
// @description     A concurrent data processing pipeline with REST API for job management.
// @host            localhost:8080
// @BasePath        /

package main

import (
	"database/sql"
	"log"
	"net/http"
	"os"
	"time"

	_ "github.com/asishmindfire/data-processing-pipeline/docs"
	"github.com/asishmindfire/data-processing-pipeline/internal/api"
	"github.com/asishmindfire/data-processing-pipeline/internal/config"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
	httpSwagger "github.com/swaggo/http-swagger"
	_ "modernc.org/sqlite"
)

func main() {
	cfg := config.LoadConfig()

	db, err := sql.Open("sqlite", cfg.DBPath)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()
	// SQLite allows one writer at a time: a single connection makes writes
	// queue up instead of failing with "database is locked"
	db.SetMaxOpenConns(1)

	schema, err := os.ReadFile("migrations/001_init.sql")
	if err != nil {
		log.Fatalf("failed to read schema: %v", err)
	}
	if _, err := db.Exec(string(schema)); err != nil {
		log.Fatalf("failed to create tables: %v", err)
	}

	jobStore := store.NewJobStore(db)
	errorStore := store.NewErrorStore(db)
	engine := pipeline.NewEngine(jobStore, errorStore, db)
	engine.SetDefaultTimeout(time.Duration(cfg.JobTimeoutSeconds) * time.Second)
	handler := api.NewHandler(jobStore, errorStore, engine, api.Defaults{
		ValidationWorkers: cfg.ValidationWorkers,
		TransformWorkers:  cfg.TransformWorkers,
	})
	router := api.NewRouter(handler)

	// Swagger UI at /swagger/index.html
	router.PathPrefix("/swagger/").Handler(httpSwagger.WrapHandler)

	// Sample input files at /testdata/..., so a job can use e.g.
	// http://localhost:8080/testdata/sample.csv as a source without
	// running a separate file server
	router.PathPrefix("/testdata/").Handler(
		http.StripPrefix("/testdata/", http.FileServer(http.Dir("testdata"))))

	log.Printf("server running at http://localhost:%s", cfg.Port)
	log.Fatal(http.ListenAndServe(":"+cfg.Port, router))
}
