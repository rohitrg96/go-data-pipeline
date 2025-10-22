package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"data-pipeline/internal/job"
)

func main() {
	jm := job.NewJobManager()

	mux := http.NewServeMux()

	// POST /api/v1/pipelines  - start job
	mux.HandleFunc("/api/v1/pipelines", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			InCount        int `json:"inCount"`
			ValidateWorkers int `json:"validateWorkers"`
			TransformWorkers int `json:"transformWorkers"`
			TimeoutSeconds int `json:"timeoutSeconds,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.InCount == 0 {
			req.InCount = 10
		}
		if req.ValidateWorkers == 0 {
			req.ValidateWorkers = 3
		}
		if req.TransformWorkers == 0 {
			req.TransformWorkers = 3
		}
		id, err := jm.StartJob(req.InCount, req.ValidateWorkers, req.TransformWorkers, req.TimeoutSeconds)
		if err != nil {
			http.Error(w, "failed to start job: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]string{"id": id})
	})

	// PATCH /api/v1/pipelines/:id/cancel
	mux.HandleFunc("/api/v1/pipelines/", func(w http.ResponseWriter, r *http.Request) {
		// this handler deals with /api/v1/pipelines/:id/cancel and /api/v1/pipelines/:id/progress
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/pipelines/")
		if path == "" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		parts := strings.Split(path, "/")
		id := parts[0]
		if len(parts) > 1 && parts[1] == "cancel" && r.Method == http.MethodPatch {
			if err := jm.CancelJob(id); err != nil {
				http.Error(w, "cancel failed: "+err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if len(parts) > 1 && parts[1] == "progress" && r.Method == http.MethodGet {
			jobMeta, prog, errs, err := jm.GetJobSnapshot(id)
			if err != nil {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			resp := map[string]interface{}{
				"job":      jobMeta,
				"progress": prog,
				"errors":   errs,
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(resp)
			return
		}
		http.Error(w, "not found", http.StatusNotFound)
	})

	addr := ":8080"
	fmt.Println("Listening on", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
