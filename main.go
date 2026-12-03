package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type event struct {
	ID   string          `json:"id"`
	Data json.RawMessage `json:"data"`
}

type engine struct {
	dir         string
	replayToken string
	queue       chan event
	mu          sync.Mutex
	workers     sync.WaitGroup
	pending     map[string]bool
	accepted    atomic.Uint64
	rejected    atomic.Uint64
	completed   atomic.Uint64
	dead        atomic.Uint64
	deliver     func(event) error
	logger      *slog.Logger
	circuit     breaker
}

var validID = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,79}$`)

// Atomic replacement keeps readers from observing a partially written record.
// Sync both the file contents and directory entry before acknowledging writes.
func persist(path string, body []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".record-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func syncDirectory(dir string) error {
	if os.PathSeparator == '\\' {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (e *engine) path(id, suffix string) string {
	// Hashing also avoids reserved DOS filenames and path aliasing.
	dir := e.dir
	if suffix == "event" {
		dir = filepath.Join(dir, "events")
	}
	return filepath.Join(dir, fmt.Sprintf("%x.%s", sha256.Sum256([]byte(id)), suffix))
}

func (e *engine) terminal(item event) (bool, error) {
	for _, suffix := range []string{"done", "dead"} {
		_, err := os.Stat(e.path(item.ID, suffix))
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

func (e *engine) process(item event) {
	defer func() {
		e.mu.Lock()
		delete(e.pending, item.ID)
		e.mu.Unlock()
	}()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		probe := e.circuit.acquire()
		err = e.deliver(item)
		e.circuit.record(probe, err)
		if err == nil {
			e.completed.Add(1)
			return
		}
		e.logger.Warn("delivery failed", "trace_id", item.ID, "attempt", attempt+1, "error", err)
		if attempt < 2 {
			time.Sleep((50 * time.Millisecond) << attempt)
		}
	}
	if err := persist(e.path(item.ID, "dead"), []byte(err.Error())); err != nil {
		e.logger.Error("dead-letter write failed", "trace_id", item.ID, "error", err)
		return
	}
	e.dead.Add(1)
}

func (e *engine) readEvent(path string) (event, error) {
	body, err := os.ReadFile(path)
	var item event
	if err != nil {
		return item, err
	}
	if json.Unmarshal(body, &item) != nil || !validID.MatchString(item.ID) || filepath.Base(e.path(item.ID, "event")) != filepath.Base(path) {
		return item, fmt.Errorf("invalid journal file %q", path)
	}
	return item, nil
}

func (e *engine) start(n int) error {
	for i := 0; i < n; i++ {
		e.workers.Add(1)
		go func() {
			defer e.workers.Done()
			for item := range e.queue {
				e.process(item)
			}
		}()
	}
	directory, err := os.Open(filepath.Join(e.dir, "events"))
	if err != nil {
		return err
	}
	defer directory.Close()
	for {
		names, err := directory.Readdirnames(128)
		for _, name := range names {
			if filepath.Ext(name) != ".event" {
				continue
			}
			item, readErr := e.readEvent(filepath.Join(e.dir, "events", name))
			if readErr != nil {
				return readErr
			}
			done, statErr := e.terminal(item)
			if statErr != nil {
				return statErr
			}
			if done {
				continue
			}
			e.mu.Lock()
			e.pending[item.ID] = true
			e.mu.Unlock()
			e.queue <- item
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (e *engine) ingest(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var item event
	if decoder.Decode(&item) != nil || decoder.Decode(new(any)) != io.EOF || !validID.MatchString(item.ID) || len(item.Data) == 0 {
		http.Error(w, "invalid event", http.StatusBadRequest)
		return
	}
	body, err := json.Marshal(item)
	if err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	w.Header().Set("X-Trace-ID", item.ID)
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.path(item.ID, "event")
	existing, readErr := os.ReadFile(p)
	if readErr == nil {
		if string(existing) != string(body) {
			http.Error(w, "id already used for different event", http.StatusConflict)
			return
		}
		done, statErr := e.terminal(item)
		if statErr != nil {
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		if done || e.pending[item.ID] {
			w.WriteHeader(http.StatusAccepted)
			return
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
		return
	}
	if len(e.queue) == cap(e.queue) {
		e.rejected.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "queue full", http.StatusTooManyRequests)
		return
	}
	if err := persist(p, body); err != nil {
		e.logger.Error("journal write failed", "trace_id", item.ID, "error", err)
		http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
		return
	}
	e.pending[item.ID] = true
	e.queue <- item
	e.accepted.Add(1)
	w.WriteHeader(http.StatusAccepted)
}

func (e *engine) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", e.ingest)
	if e.replayToken != "" {
		mux.HandleFunc("POST /v1/operator/dead-letters/{id}/replays/{request}", e.replay(e.replayToken))
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "pulsestream_accepted_total %d\npulsestream_rejected_total %d\npulsestream_completed_total %d\npulsestream_dead_total %d\npulsestream_queue_depth %d\n", e.accepted.Load(), e.rejected.Load(), e.completed.Load(), e.dead.Load(), len(e.queue))
	})
	return mux
}

func workerCount(raw string) (int, error) {
	if raw == "" {
		return 8, nil
	}
	count, err := strconv.Atoi(raw)
	if err != nil || count < 1 || count > 64 {
		return 0, errors.New("PULSESTREAM_WORKERS must be in [1, 64]")
	}
	return count, nil
}

// Producers must finish before the queue closes. A timeout leaves unfinished
// journal records for startup replay and asks main to exit with an error.
func (e *engine) drain(ctx context.Context, server *http.Server) error {
	if err := server.Shutdown(ctx); err != nil {
		return err
	}
	close(e.queue)
	done := make(chan struct{})
	go func() { e.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func run() error {
	workers, err := workerCount(os.Getenv("PULSESTREAM_WORKERS"))
	if err != nil {
		return err
	}
	dir := os.Getenv("PULSESTREAM_DATA")
	if dir == "" {
		dir = "./journal"
	}
	address := os.Getenv("PULSESTREAM_ADDR")
	if address == "" {
		address = "127.0.0.1:8080"
	}
	if err := os.MkdirAll(filepath.Join(dir, "events"), 0700); err != nil {
		return err
	}
	e := &engine{dir: dir, replayToken: os.Getenv("PULSESTREAM_REPLAY_TOKEN"), queue: make(chan event, 256), pending: make(map[string]bool), logger: slog.New(slog.NewJSONHandler(os.Stderr, nil))}
	e.deliver = func(item event) error { return persist(e.path(item.ID, "done"), item.Data) }
	if err := e.start(workers); err != nil {
		close(e.queue)
		e.workers.Wait()
		return err
	}
	srv := &http.Server{Addr: address, Handler: e.routes(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	exit := make(chan error, 1)
	go func() { exit <- srv.ListenAndServe() }()
	select {
	case err := <-exit:
		close(e.queue)
		e.workers.Wait()
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return e.drain(drain, srv)
	}
}

func main() {
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}
