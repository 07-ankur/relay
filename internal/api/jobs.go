package api

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"relay/internal/jobs"
	"relay/internal/storage"
)

// createJobRequest is the JSON body the client sends.
type createJobRequest struct {
	Type        string          `json:"type"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts int             `json:"max_attempts"`
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	var req createJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid JSON")
		return
	}

	// Check the input and fill in defaults.
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "Missing job type")
		return
	}
	if req.Queue == "" {
		req.Queue = "default"
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage("{}")
	}
	if req.MaxAttempts <= 0 {
		req.MaxAttempts = 3
	}

	now := time.Now().UTC()
	job := &jobs.Job{
		ID:          uuid.NewString(),
		Type:        req.Type,
		Queue:       req.Queue,
		Payload:     req.Payload,
		MaxAttempts: req.MaxAttempts,
		Status:      jobs.StatusQueued,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	// Save first then queue.
	if err := s.store.Create(r.Context(), job); err != nil {
		log.Printf("Error creating job: %v", err)
		writeError(w, http.StatusInternalServerError, "Failed to create job")
		return
	}

	if err := s.queue.Enqueue(r.Context(), job.Queue, job.ID); err != nil {
		log.Printf("Error enqueueing job: %v", err)
		writeError(w, http.StatusInternalServerError, "Failed to enqueue job")
		return
	}

	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")

	// A bad ID can never match a job, so answer early.
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid job ID")
		return
	}

	job, err := s.store.Get(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		writeError(w, http.StatusNotFound, "Job not found")
		return
	}
	if err != nil {
		log.Printf("Error fetching job: %v", err)
		writeError(w, http.StatusInternalServerError, "Failed to fetch job")
		return
	}
	writeJSON(w, http.StatusOK, job)
}
