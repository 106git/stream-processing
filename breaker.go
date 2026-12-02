package main

import (
 "sync"
 "time"
)

// breaker limits checks against a failed sink to one probe per cooldown.
type breaker struct {
 mu sync.Mutex
 failures int
 until time.Time
 probing bool
}

func (b *breaker) acquire() bool {
 for {
  b.mu.Lock()
  if b.until.IsZero() {
   b.mu.Unlock()
   return false
  }
  wait := time.Until(b.until)
  if wait <= 0 && !b.probing {
   b.probing = true
   b.mu.Unlock()
   return true
  }
  b.mu.Unlock()
  if wait <= 0 { wait = 20*time.Millisecond }
  time.Sleep(wait)
 }
}

func (b *breaker) record(probe bool, err error) {
 b.mu.Lock()
 defer b.mu.Unlock()
 if probe { b.probing = false }
 if !probe && !b.until.IsZero() { return }
 if err == nil {
  b.failures = 0
  b.until = time.Time{}
  return
 }
 b.failures++
 if probe || b.failures >= 3 { b.until = time.Now().Add(time.Second) }
}
