package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
)

// The audit filename ties a replay request to its event. The archived body
// preserves the original failure reason. Renaming is the replay commit point:
// startup sees either a terminal dead letter or work eligible for recovery.
func (e *engine) replay(token string) http.HandlerFunc {
	expected := sha256.Sum256([]byte("Bearer " + token))
	return func(w http.ResponseWriter, r *http.Request) {
		actual := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "operator authorization required", http.StatusUnauthorized)
			return
		}
		id, request := r.PathValue("id"), r.PathValue("request")
		if !validID.MatchString(id) || !validID.MatchString(request) {
			http.Error(w, "invalid event or replay ID", http.StatusBadRequest)
			return
		}
		w.Header().Set("X-Trace-ID", id)
		e.mu.Lock()
		defer e.mu.Unlock()

		audit := filepath.Join(e.dir, fmt.Sprintf("%x.replay-%s", sha256.Sum256([]byte(id)), request))
		if _, err := os.Stat(audit); err == nil {
			if err := syncDirectory(e.dir); err != nil {
				http.Error(w, "journal sync failed", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			return
		} else if !errors.Is(err, os.ErrNotExist) {
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		if e.pending[id] {
			http.Error(w, "event is already in flight", http.StatusConflict)
			return
		}
		if _, err := os.Stat(e.path(id, "done")); err == nil {
			http.Error(w, "event already delivered", http.StatusConflict)
			return
		} else if !errors.Is(err, os.ErrNotExist) {
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		item, err := e.readEvent(e.path(id, "event"))
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "event not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		dead := e.path(id, "dead")
		if _, err := os.Stat(dead); errors.Is(err, os.ErrNotExist) {
			http.Error(w, "event is not dead-lettered", http.StatusConflict)
			return
		} else if err != nil {
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		if len(e.queue) == cap(e.queue) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "queue full", http.StatusTooManyRequests)
			return
		}
		if err := os.Rename(dead, audit); err != nil {
			e.logger.Error("dead-letter archive failed", "trace_id", id, "replay_id", request, "error", err)
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		err = syncDirectory(e.dir)
		e.pending[id] = true
		e.queue <- item
		e.logger.Info("dead-letter replay queued", "trace_id", id, "replay_id", request)
		if err != nil {
			e.logger.Error("replay directory sync failed", "trace_id", id, "replay_id", request, "error", err)
			http.Error(w, "journal sync failed", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}
