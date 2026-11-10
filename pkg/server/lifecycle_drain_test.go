package server

import (
	"context"
	"testing"
	"time"
)

type drainingComponent struct {
	drained, stopped bool
}

func (c *drainingComponent) Name() string                    { return "draining" }
func (c *drainingComponent) Start(ctx context.Context) error { return nil }
func (c *drainingComponent) Stop(ctx context.Context) error  { c.stopped = true; return nil }
func (c *drainingComponent) Health() HealthStatus            { return HealthStatus{Healthy: true} }
func (c *drainingComponent) Drain(ctx context.Context) error { c.drained = true; return nil }

// Stop waited out the whole drain timeout even when nothing was running
// (10 s for every server shutdown). With components that drain, it waits
// only for them.
func TestLifecycleStopWaitsForDrainersOnly(t *testing.T) {
	l := NewLifecycle(&LifecycleConfig{
		StartupTimeout: time.Second, DrainTimeout: 5 * time.Second,
		ShutdownTimeout: time.Second, HealthCheckInterval: time.Second,
	})
	comp := &drainingComponent{}
	l.RegisterComponent(comp)
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := l.Stop(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Stop took %v with nothing to drain", elapsed)
	}
	if !comp.drained || !comp.stopped {
		t.Fatalf("drained=%v stopped=%v", comp.drained, comp.stopped)
	}
}
