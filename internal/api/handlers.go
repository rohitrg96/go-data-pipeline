package api

import (
	"encoding/json"
	"net/http"
	"strings"

	"data-pipeline/internal/job"
)

// APIHandler holds dependencies like JobManager.
type APIHandler struct {
	Jobs *job.JobManager
}

// respond helper
func respondJSON(w http.ResponseWriter, code int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(data)
}

// POST /api/v1/pipelines - start job
func (h *APIHandler) StartPipeline(w http.ResponseWriter, r *http.Request) {
	type Req struct {
		InCount      int `json:"inCount"`
		ValWorkers   int `json:"valWorkers"`
		TransWorkers int `json:"transWorkers"`
		TimeoutSecs  int `json:"timeoutSecs"`
	}

	var req Req
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	jobID, err := h.Jobs.StartJob(req.InCount, req.ValWorkers, req.TransWorkers, req.TimeoutSecs)
	if err != nil {
		respondJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	respondJSON(w, http.StatusCreated, map[string]string{"jobId": jobID})
}

// GET /api/v1/pipelines - list all jobs
func (h *APIHandler) ListJobs(w http.ResponseWriter, r *http.Request) {
	list := h.Jobs.ListJobs()
	respondJSON(w, 200, list)
}

// GET /api/v1/pipelines/:id - job details
func (h *APIHandler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/v1/pipelines/")
	job, prog, errs, err := h.Jobs.GetJobSnapshot(id)
	if err != nil {
		respondJSON(w, 404, map[string]string{"error": err.Error()})
		return
	}
	respondJSON(w, 200, map[string]interface{}{
		"job":      job,
		"progress": prog,
		"errors":   errs,
	})
}

// GET /api/v1/pipelines/:id/progress
func (h *APIHandler) GetProgress(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/pipelines/"), "/progress")
	job, prog, _, err := h.Jobs.GetJobSnapshot(id)
	if err != nil {
		respondJSON(w, 404, map[string]string{"error": err.Error()})
		return
	}
	respondJSON(w, 200, map[string]interface{}{
		"jobId":    job.ID,
		"progress": prog,
	})
}

// GET /api/v1/pipelines/:id/errors
func (h *APIHandler) GetErrors(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/pipelines/"), "/errors")
	_, _, errs, err := h.Jobs.GetJobSnapshot(id)
	if err != nil {
		respondJSON(w, 404, map[string]string{"error": err.Error()})
		return
	}
	respondJSON(w, 200, errs)
}

// PATCH /api/v1/pipelines/:id/cancel
func (h *APIHandler) CancelJob(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/pipelines/"), "/cancel")
	err := h.Jobs.CancelJob(id)
	if err != nil {
		respondJSON(w, 404, map[string]string{"error": err.Error()})
		return
	}
	respondJSON(w, 200, map[string]string{"status": "cancelled"})
}
