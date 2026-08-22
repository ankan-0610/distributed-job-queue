package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"gorelay/internal/domain"
	"gorelay/internal/repository"
)

const apiVersion = "/api/v1"

type APIResponse struct {
	Status string      `json:"status"`
	Data   interface{} `json:"data,omitempty"`
	Error  string      `json:"error,omitempty"`
}

type Server struct {
	Store repository.QueueStore
}

func (s *Server) CreateJobTemplate(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Name                  string            `json:"name"`
		Description           string            `json:"description"`
		Command               string            `json:"command"`
		DefaultArgs           []string          `json:"default_args"`
		DefaultEnv            map[string]string `json:"default_env"`
		DefaultMaxRetries     int               `json:"default_max_retries"`
		DefaultTimeoutSeconds int               `json:"default_timeout_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "invalid request body"})
		return
	}
	if input.Name == "" || input.Command == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "name and command are required"})
		return
	}
	jobTemplate := domain.NewJobTemplate(input.Name, input.Description, input.Command, input.DefaultArgs, input.DefaultEnv, input.DefaultMaxRetries, input.DefaultTimeoutSeconds)
	if err := s.Store.CreateTemplate(context.Background(), jobTemplate); err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, APIResponse{Status: "success", Data: jobTemplate})
}

func (s *Server) ListJobTemplates(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	items, total, err := s.Store.ListTemplates(r.Context(), limit, offset)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]interface{}{"items": items, "total": total}})
}

func (s *Server) GetJobTemplate(w http.ResponseWriter, r *http.Request) {
	id := pathParam(r, "id")
	tpl, err := s.Store.GetTemplateByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repository.ErrTemplateNotFound) {
			writeJSON(w, http.StatusNotFound, APIResponse{Status: "error", Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: tpl})
}

func (s *Server) TriggerJobFromTemplate(w http.ResponseWriter, r *http.Request) {
	id := pathParam(r, "id")
	var input map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "invalid JSON payload"})
		return
	}
	job, err := s.Store.TriggerJobFromTemplate(r.Context(), id, input)
	if err != nil {
		if errors.Is(err, repository.ErrTemplateNotFound) {
			writeJSON(w, http.StatusNotFound, APIResponse{Status: "error", Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, APIResponse{Status: "success", Data: job})
}

func (s *Server) ListJobs(w http.ResponseWriter, r *http.Request) {
	templateID := r.URL.Query().Get("template_id")
	state := domain.JobState(r.URL.Query().Get("state"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	items, total, err := s.Store.ListJobs(r.Context(), templateID, state, limit, offset)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]interface{}{"items": items, "total": total}})
}

func (s *Server) GetJob(w http.ResponseWriter, r *http.Request) {
	id := pathParam(r, "id")
	job, err := s.Store.GetJobByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repository.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, APIResponse{Status: "error", Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: job})
}

func (s *Server) CancelJob(w http.ResponseWriter, r *http.Request) {
	id := pathParam(r, "id")
	if err := s.Store.CancelJob(r.Context(), id); err != nil {
		switch {
		case errors.Is(err, repository.ErrJobNotFound):
			writeJSON(w, http.StatusNotFound, APIResponse{Status: "error", Error: err.Error()})
		case errors.Is(err, repository.ErrJobNotCancelable):
			writeJSON(w, http.StatusConflict, APIResponse{Status: "error", Error: err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		}
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]bool{"cancelled": true}})
}

func (s *Server) DequeueJob(w http.ResponseWriter, r *http.Request) {
	var input struct {
		WorkerID                 string `json:"worker_id"`
		VisibilityTimeoutSeconds int    `json:"visibility_timeout_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "invalid request body"})
		return
	}
	if input.WorkerID == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "worker_id is required"})
		return
	}
	job, err := s.Store.DequeueJob(r.Context(), input.WorkerID, time.Duration(input.VisibilityTimeoutSeconds)*time.Second)
	if err != nil {
		if errors.Is(err, repository.ErrNoJobAvailable) {
			writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: nil})
			return
		}
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: job})
}

func (s *Server) AckJob(w http.ResponseWriter, r *http.Request) {
	var input struct {
		JobID    string `json:"job_id"`
		WorkerID string `json:"worker_id"`
		Stdout   string `json:"stdout"`
		Stderr   string `json:"stderr"`
	}
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "invalid request body"})
		return
	}
	if input.JobID == "" {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "job_id is required"})
		return
	}
	if err := s.Store.AckJob(r.Context(), input.JobID, input.Stdout, input.Stderr); err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]string{"job_id": input.JobID, "status": "acked"}})
}

func (s *Server) NackJob(w http.ResponseWriter, r *http.Request) {
	var input struct {
		JobID        string `json:"job_id"`
		WorkerID     string `json:"worker_id"`
		ErrorMessage string `json:"error_message"`
		Stdout       string `json:"stdout"`
		Stderr       string `json:"stderr"`
	}
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		writeJSON(w, http.StatusBadRequest, APIResponse{Status: "error", Error: "invalid request body"})
		return
	}
	if err := s.Store.NackJob(r.Context(), input.JobID, input.ErrorMessage, input.Stdout, input.Stderr); err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]string{"job_id": input.JobID, "status": "nacked"}})
}

func (s *Server) ListDLQ(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	items, total, err := s.Store.ListDLQ(r.Context(), limit, offset)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]interface{}{"items": items, "total": total}})
}

func (s *Server) ReplayDLQ(w http.ResponseWriter, r *http.Request) {
	id := pathParam(r, "id")
	if err := s.Store.ReplayDLQ(r.Context(), id); err != nil {
		writeJSON(w, http.StatusNotFound, APIResponse{Status: "error", Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, APIResponse{Status: "success", Data: map[string]bool{"replayed": true}})
}

func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/job-templates", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			s.CreateJobTemplate(w, r)
		case http.MethodGet:
			s.ListJobTemplates(w, r)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/api/v1/job-templates/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.GetJobTemplate(w, r)
	})
	mux.HandleFunc("/api/v1/job-templates/{id}/trigger", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.TriggerJobFromTemplate(w, r)
	})
	mux.HandleFunc("/api/v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.ListJobs(w, r)
	})
	mux.HandleFunc("/api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.GetJob(w, r)
		case http.MethodPost:
			s.CancelJob(w, r)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/api/v1/workers/dequeue", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.DequeueJob(w, r)
	})
	mux.HandleFunc("/api/v1/workers/ack", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.AckJob(w, r)
	})
	mux.HandleFunc("/api/v1/workers/nack", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.NackJob(w, r)
	})
	mux.HandleFunc("/api/v1/dlq", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.ListDLQ(w, r)
	})
	mux.HandleFunc("/api/v1/dlq/{id}/replay", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.ReplayDLQ(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload APIResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func pathParam(r *http.Request, key string) string {
	return r.PathValue(key)
}
