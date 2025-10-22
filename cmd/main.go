package main

import (
	"fmt"
	"log"
	"net/http"

	"data-pipeline/internal/api"
	"data-pipeline/internal/job"
)

func main() {
	// 1. Create JobManager instance (core logic)
	jm := job.NewJobManager()

	// 2. Create API handler and wire dependencies
	apiHandler := &api.APIHandler{
		Jobs: jm,
	}

	// 3. Create mux and register all routes
	mux := http.NewServeMux()
	apiHandler.RegisterRoutes(mux)

	// 4. Start HTTP server
	addr := ":8080"
	fmt.Println("🚀 Server running on", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
