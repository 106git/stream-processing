package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerBound(t *testing.T) {
	e := testEngine(t.TempDir(), 3)
	var active atomic.Int32
	var peak atomic.Int32
	entered := make(chan struct{}, 11)
	release := make(chan struct{})
	e.deliver = func(event) error {
		count := active.Add(1)
		for previous := peak.Load(); count > previous && !peak.CompareAndSwap(previous, count); previous = peak.Load() {
		}
		entered <- struct{}{}
		<-release
		active.Add(-1)
		return nil
	}
	if err := e.start(8); err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(release)
		close(e.queue)
		e.workers.Wait()
		if peak.Load() != 8 || e.completed.Load() != 11 {
			t.Errorf("peak=%d completed=%d", peak.Load(), e.completed.Load())
		}
	}()
	for i := 0; i < 8; i++ {
		if got := post(e, fmt.Sprintf("worker-%d", i), i); got != 202 {
			t.Fatalf("worker admission: %d", got)
		}
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not enter delivery")
		}
	}
	for i := 0; i < 3; i++ {
		if got := post(e, fmt.Sprintf("queued-%d", i), i); got != 202 {
			t.Fatalf("queue admission: %d", got)
		}
	}
	if got := post(e, "overflow", 1); got != 429 || len(e.queue) != 3 {
		t.Fatalf("overflow status=%d depth=%d", got, len(e.queue))
	}
}

func TestReplayConcurrentAndRecovery(t *testing.T) {
	e := testEngine(t.TempDir(), 1)
	if got := post(e, "failed", 1); got != 202 {
		t.Fatal(got)
	}
	<-e.queue
	delete(e.pending, "failed")
	if err := persist(e.path("failed", "dead"), []byte("sink failed")); err != nil {
		t.Fatal(err)
	}
	replay := func(e *engine, id, request, auth string) int {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/v1/operator/dead-letters/"+id+"/replays/"+request, nil)
		r.Header.Set("Authorization", auth)
		e.routes().ServeHTTP(w, r)
		return w.Code
	}
	const auth = "Bearer test-operator-token"
	if got := replay(e, "failed", "first", auth); got != 404 {
		t.Fatal(got)
	}
	e.replayToken = "test-operator-token"
	if got := replay(e, "failed", "first", "Bearer wrong"); got != 401 {
		t.Fatal(got)
	}
	e.queue <- event{ID: "occupied"}
	if got := replay(e, "failed", "first", auth); got != 429 {
		t.Fatal(got)
	}
	if _, err := os.Stat(e.path("failed", "dead")); err != nil {
		t.Fatal(err)
	}
	<-e.queue
	var operators sync.WaitGroup
	for range 32 {
		operators.Add(1)
		go func() {
			defer operators.Done()
			if got := replay(e, "failed", "first", auth); got != 202 {
				t.Errorf("concurrent replay status=%d", got)
			}
		}()
	}
	operators.Wait()
	if len(e.queue) != 1 {
		t.Fatalf("queued %d replays", len(e.queue))
	}
	if got := replay(e, "failed", "second", auth); got != 409 {
		t.Fatal(got)
	}
	after := testEngine(e.dir, 1)
	after.replayToken = e.replayToken
	if err := after.start(1); err != nil {
		t.Fatal(err)
	}
	close(after.queue)
	after.workers.Wait()
	if after.completed.Load() != 1 {
		t.Fatal("restart did not complete exactly one replay")
	}
	if got := replay(after, "failed", "first", auth); got != 202 {
		t.Fatal(got)
	}
	if got := replay(after, "failed", "second", auth); got != 409 {
		t.Fatal(got)
	}
}
