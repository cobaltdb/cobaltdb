package protocol

import (
	"context"
	"testing"
	"time"
)

// A client that gives up on a long SELECT (go-sql-driver closes the
// connection when the context ends) must not leave it running: the server
// learnt of the close only when it wrote the result.
func TestClosedClientCancelsRunningSelect(t *testing.T) {
	srv, db := startDrainTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	var v int
	if err := db.QueryRowContext(ctx, "SELECT SLEEP(5)").Scan(&v); err == nil {
		t.Fatal("the SELECT outlived its context")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		running := 0
		srv.mu.Lock()
		for _, c := range srv.sessions {
			if _, _, info, _ := c.activity.snapshot(); info != "" {
				running++
			}
		}
		srv.mu.Unlock()
		if running == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d statement(s) still running 3 s after their client closed", running)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
