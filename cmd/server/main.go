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

	_ "github.com/asishmindfire/data-processing-pipeline/docs"
	"github.com/asishmindfire/data-processing-pipeline/internal/api"
	"github.com/asishmindfire/data-processing-pipeline/internal/config"
	"github.com/asishmindfire/data-processing-pipeline/internal/pipeline"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
	_ "modernc.org/sqlite"
	httpSwagger "github.com/swaggo/http-swagger"
)

func main() {
	cfg := config.LoadConfig()

	db, err := sql.Open("sqlite", cfg.DBPath)
	db.SetMaxOpenConns(1)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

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
	handler := api.NewHandler(jobStore, errorStore, engine)
	router := api.NewRouter(handler)

	// Swagger UI at /swagger/index.html
	router.PathPrefix("/swagger/").Handler(httpSwagger.WrapHandler)

	log.Printf("server running at http://localhost:%s", cfg.Port)
	log.Fatal(http.ListenAndServe(":"+cfg.Port, router))
}
