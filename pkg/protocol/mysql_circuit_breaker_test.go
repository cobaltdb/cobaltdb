package protocol

import (
	"bytes"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

type trackingGuard struct {
	calls []string
	err   error
}

func (g *trackingGuard) GuardStatement(sql string, fn func() error) error {
	g.calls = append(g.calls, sql)
	if g.err != nil {
		return g.err
	}
	return fn()
}

func TestMySQLClient_UsesStatementGuardForQueriesAndWrites(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	guard := &trackingGuard{}
	srv.SetStatementGuard(guard)

	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server: srv,
		conn:   &captureConn{w: &wireBuf},
		connID: 1,
	}
	c.resetSession()

	if err := c.handleQuery("CREATE TABLE cb_test (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("handleQuery CREATE: %v", err)
	}
	if err := c.handleQuery("INSERT INTO cb_test VALUES (1)"); err != nil {
		t.Fatalf("handleQuery INSERT: %v", err)
	}
	if err := c.handleQuery("SELECT id FROM cb_test"); err != nil {
		t.Fatalf("handleQuery SELECT: %v", err)
	}

	if len(guard.calls) != 3 {
		t.Fatalf("expected 3 guarded statement calls, got %d: %v", len(guard.calls), guard.calls)
	}

	// Verify open circuit breaker rejects MySQL queries immediately.
	wireBuf.Reset()
	guard.err = engine.ErrCircuitOpen
	if err := c.handleQuery("SELECT id FROM cb_test"); err != nil {
		t.Fatalf("handleQuery under open breaker: %v", err)
	}
	raw := wireBuf.Bytes()
	if len(raw) < 7 || raw[4] != 0xff {
		t.Fatalf("expected MySQL ERR packet under open breaker, got %x", raw)
	}
	errCode := uint16(raw[5]) | uint16(raw[6])<<8
	if errCode != 1040 {
		t.Fatalf("expected MySQL error code 1040 for ErrCircuitOpen, got %d (%q)", errCode, raw)
	}
}
