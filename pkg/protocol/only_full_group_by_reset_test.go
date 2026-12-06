package protocol

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A MySQL connection's session enforces ONLY_FULL_GROUP_BY (MySQL 8.4's
// default sql_mode). A session that turned it off gets it back with
// COM_RESET_CONNECTION, which gives the connection a fresh session, as
// MySQL resets session variables there.
func TestResetConnectionRestoresOnlyFullGroupBy(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{CoreStorage: engine.CoreStorage{InMemory: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE g (id INT PRIMARY KEY, label VARCHAR(10), n INT)"); err != nil {
		t.Fatal(err)
	}
	c := &MySQLClient{conn: newMockConn(), server: NewMySQLServer(db, "test"), stmts: make(map[uint32]*preparedStmt)}
	c.resetSession()
	const q = "SELECT label, n FROM g GROUP BY label"
	run := func() error {
		rows, err := db.Query(engine.WithSession(ctx, c.session), q)
		if err == nil {
			_ = rows.Close()
		}
		return err
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "is not functionally dependent on columns in GROUP BY clause") {
		t.Fatalf("new connection: %v, want 1055", err)
	}
	if _, err := db.Exec(engine.WithSession(ctx, c.session), "SET SESSION sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil {
		t.Fatalf("sql_mode '': %v", err)
	}
	if err := c.handleResetConnection(); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "is not functionally dependent on columns in GROUP BY clause") {
		t.Fatalf("after COM_RESET_CONNECTION: %v, want 1055", err)
	}
}
