package api

import (
	"net/http"
)

func (h *APIHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/pipelines", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			h.StartPipeline(w, r)
		} else if r.Method == http.MethodGet {
			h.ListJobs(w, r)
		} else {
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/api/v1/pipelines/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case r.Method == http.MethodGet && pathHasSuffix(path, "/progress"):
			h.GetProgress(w, r)
		case r.Method == http.MethodGet && pathHasSuffix(path, "/errors"):
			h.GetErrors(w, r)
		case r.Method == http.MethodPatch && pathHasSuffix(path, "/cancel"):
			h.CancelJob(w, r)
		case r.Method == http.MethodGet:
			h.GetJob(w, r)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

func pathHasSuffix(path, suffix string) bool {
	return len(path) >= len(suffix) && path[len(path)-len(suffix):] == suffix
}
