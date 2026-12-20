package api

import (
	"log"
	"net/http"
)

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.workers.List(r.Context())
	if err != nil {
		log.Printf("Error listing workers: %v", err)
		writeError(w, http.StatusInternalServerError, "Failed to list workers")
		return
	}
	writeJSON(w, http.StatusOK, workers)
}