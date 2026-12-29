package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A running server whose database failed (a failed write-ahead log refuses
// every commit until a restart) must fail its probes: they reported it
// healthy, so load balancers kept routing to a server answering every
// statement with an error.
func TestHealthProbesReportDatabaseFailure(t *testing.T) {
	lc := DefaultLifecycleConfig()
	lc.DrainTimeout = time.Millisecond
	ps := NewProductionServer(nil, &ProductionConfig{Lifecycle: lc})
	if err := ps.Lifecycle.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ps.Lifecycle.Stop() }()
	mux := ps.healthMux()
	get := func(path string) (int, string) {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "127.0.0.1:1234"
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	for _, p := range []string{"/health", "/ready", "/healthz"} {
		if code, body := get(p); code != http.StatusOK {
			t.Fatalf("healthy %s: %d %s", p, code, body)
		}
	}

	ps.dbWarning = func() string { return "3 checkpoint(s) failed since then" }
	if code, body := get("/healthz"); code != http.StatusOK || !strings.Contains(body, `"warning":"3 checkpoint(s) failed`) {
		t.Fatalf("degraded /healthz: %d %s", code, body)
	}
	if code, _ := get("/ready"); code != http.StatusOK {
		t.Fatalf("degraded /ready: %d", code)
	}

	ps.dbHealth = func() error { return errors.New("the write-ahead log failed, restart the server: disk full") }
	for _, p := range []string{"/health", "/ready", "/healthz"} {
		code, body := get(p)
		if code != http.StatusServiceUnavailable || !strings.Contains(body, "disk full") {
			t.Fatalf("failed database %s: %d %s", p, code, body)
		}
	}
	if ps.IsHealthy() {
		t.Fatal("IsHealthy with a failed database")
	}
}
