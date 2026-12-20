package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"relay/internal/queue"
	"relay/internal/storage"
)

// Server holds what the http handlers need.
type Server struct {
	store *storage.JobStore
	workers *storage.WorkerStore
	queue *queue.Queue
}

func NewServer(store *storage.JobStore, workers *storage.WorkerStore, queue *queue.Queue) *Server {
	return &Server{store: store, workers: workers, queue: queue}
}

// Routes connects each URL to the function that handles it.
func (s *Server) Routes() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Logger)     // Log each request
	r.Use(middleware.Recoverer)  // A panic in a handler doesn't crash the server

	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status":"ok"})
	})
	r.Post("/v1/jobs", s.createJob)
	r.Get("/v1/jobs/{id}", s.getJob)
	r.Get("/v1/workers", s.listWorkers)

	return r
}