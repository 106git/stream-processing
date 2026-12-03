package main

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestDrainDeadline(t *testing.T) {
	e := &engine{queue: make(chan event)}
	e.workers.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	server := &http.Server{}
	err := e.drain(ctx, server)
	e.workers.Done()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain returned %v", err)
	}
}

func TestWorkerConfiguration(t *testing.T) {
	for _, test := range []struct {
		raw  string
		want int
	}{
		{"", 8}, {"1", 1}, {"64", 64}, {"0", 0}, {"65", 0}, {"foo", 0},
	} {
		got, err := workerCount(test.raw)
		if got != test.want || (err == nil) != (test.want != 0) {
			t.Fatalf("workers %q returned %d %v", test.raw, got, err)
		}
	}
}
