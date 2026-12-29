package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// A job whose timeout ends during a retry backoff returns its error at
// once instead of waiting out the delay or trying again.
func TestRunJobRetryStopsWhenJobTimesOut(t *testing.T) {
	s := New(1, nil)
	defer s.Stop()
	var calls atomic.Int32
	failure := errors.New("boom")
	if err := s.Register(&Job{
		ID:         "retry-timeout",
		Interval:   time.Hour,
		Enabled:    true,
		Timeout:    50 * time.Millisecond,
		MaxRetries: 5,
		RetryDelay: time.Hour,
		Fn: func(context.Context) error {
			calls.Add(1)
			return failure
		},
	}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := s.Trigger("retry-timeout"); !errors.Is(err, failure) {
		t.Fatalf("Trigger = %v, want %v", err, failure)
	}
	if elapsed := time.Since(start); elapsed > 30*time.Second {
		t.Fatalf("Trigger waited %v for the retry delay", elapsed)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("job ran %d times, want 1", n)
	}
}

// A negative MaxRetries means no retry.
func TestRunJobNegativeMaxRetriesRunsOnce(t *testing.T) {
	s := New(1, nil)
	defer s.Stop()
	var calls atomic.Int32
	if err := s.Register(&Job{
		ID:         "negative-retries",
		Interval:   time.Hour,
		Enabled:    true,
		MaxRetries: -3,
		Fn: func(context.Context) error {
			calls.Add(1)
			return errors.New("fail")
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Trigger("negative-retries"); err == nil {
		t.Fatal("Trigger succeeded, want the job's error")
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("job ran %d times, want 1", n)
	}
}

// A Scheduler built without New has no run context: a job still runs, on
// a background context.
func TestRunJobWithoutRunContext(t *testing.T) {
	j := &Job{ID: "bare", Interval: time.Hour, Enabled: true, Fn: func(ctx context.Context) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return nil
	}}
	s := &Scheduler{jobs: map[string]*Job{"bare": j}, logger: &noopLogger{}}
	if err := s.runJob(j); err != nil {
		t.Fatalf("runJob = %v", err)
	}
	if j.Status != JobStatusIdle || j.RunCount != 1 {
		t.Fatalf("status %s, runs %d", j.Status, j.RunCount)
	}
}
