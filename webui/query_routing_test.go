package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Regression tests for statement routing in handleQuery. Routing used a
// hand-rolled HasPrefix list that omitted DESC (and PRAGMA/VALUES), diverging
// from classifyQuery — the authorization authority — so "DESC t" was
// authorized as a read but executed via db.Exec, which rejects reads with
// "use Query() instead of Exec() for SELECT/SHOW statements". The fix routes
// on the already-computed classification (class == classRead).

func newQueryRoutingServer(t *testing.T) *Server {
	t.Helper()
	db, err := engine.Open(":memory:", &engine.Options{CoreStorage: engine.CoreStorage{InMemory: true}})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT, name VARCHAR(20))"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (1,'x')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	return &Server{db: db}
}

func postQueryForRouting(t *testing.T, srv *Server, sql string) *QueryResponse {
	t.Helper()
	body := fmt.Sprintf(`{"query":%q}`, sql)
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req = withPrincipal(req, principal{ID: "admin", Name: "admin", Role: RoleAdmin})
	rec := httptest.NewRecorder()
	srv.handleQuery(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST %q status = %d, body %s", sql, rec.Code, rec.Body.String())
	}
	var resp QueryResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response for %q: %v", sql, err)
	}
	return &resp
}

// postQueryAs runs a statement as the given principal and returns the HTTP
// status and the decoded response (no status assertion).
func postQueryAs(t *testing.T, srv *Server, p principal, sql string) (int, QueryResponse) {
	t.Helper()
	body := fmt.Sprintf(`{"query":%q}`, sql)
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req = withPrincipal(req, p)
	rec := httptest.NewRecorder()
	srv.handleQuery(rec, req)
	var resp QueryResponse
	if rec.Body.Len() > 0 {
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response for %q: %v", sql, err)
		}
	}
	return rec.Code, resp
}

// rowNameForRouting reads a row's name straight from the engine, so an
// assertion about a write does not depend on the response body.
func rowNameForRouting(t *testing.T, srv *Server, id string) string {
	t.Helper()
	rows, err := srv.db.Query(context.Background(), "SELECT name FROM t WHERE id = "+id)
	if err != nil {
		t.Fatalf("select name: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return "<no row>"
	}
	var name string
	if err := rows.Scan(&name); err != nil {
		t.Fatalf("scan name: %v", err)
	}
	return name
}

func TestQueryRoutingDescReturnsColumns(t *testing.T) {
	srv := newQueryRoutingServer(t)
	resp := postQueryForRouting(t, srv, "DESC t")
	if !resp.Success {
		t.Fatalf("DESC t failed: %s — reads must route through Query, not Exec", resp.Message)
	}
	foundField := false
	for _, col := range resp.Columns {
		if col == "Field" {
			foundField = true
		}
	}
	if !foundField || len(resp.Rows) == 0 {
		t.Fatalf("DESC t returned cols=%v rows=%d; want the DESCRIBE listing", resp.Columns, resp.Rows)
	}
}

func TestQueryRoutingReadOnlyDescReturnsColumns(t *testing.T) {
	srv := newQueryRoutingServer(t)
	body := fmt.Sprintf(`{"query":%q}`, "DESC t")
	req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
	req = withPrincipal(req, principal{ID: "ro", Name: "ro", Role: RoleReadOnly})
	rec := httptest.NewRecorder()
	srv.handleQuery(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("readonly DESC t status = %d, body %s", rec.Code, rec.Body.String())
	}
	var resp QueryResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !resp.Success {
		t.Fatalf("readonly DESC t failed: %s", resp.Message)
	}
}

func TestQueryRoutingControlsUnchanged(t *testing.T) {
	srv := newQueryRoutingServer(t)

	// Control: DESCRIBE (spelled out) already routed correctly.
	if resp := postQueryForRouting(t, srv, "DESCRIBE t"); !resp.Success || len(resp.Columns) == 0 {
		t.Fatalf("DESCRIBE t = %+v; want success with columns", resp)
	}

	// Control: writes still route through Exec and report success.
	resp := postQueryForRouting(t, srv, "INSERT INTO t VALUES (2,'y')")
	if !resp.Success {
		t.Fatalf("INSERT t = %+v; want success", resp)
	}

	// Control: plain SELECT still returns rows.
	resp = postQueryForRouting(t, srv, "SELECT * FROM t")
	if !resp.Success || len(resp.Rows) == 0 {
		t.Fatalf("SELECT * FROM t = %+v; want rows", resp)
	}
}

// A data-changing CTE must not be authorized as a read. The dialect parses
// WITH ... INSERT|UPDATE|DELETE, and classifyQuery used to class every
// WITH-prefixed statement as a read, so a read-only token could run a write
// (the engine's read path executes an UPDATE/DELETE that carries a RETURNING
// clause). The statement is now classified by what it does.
func TestQueryRoutingReadOnlyCannotWriteViaWithCTE(t *testing.T) {
	srv := newQueryRoutingServer(t)
	ro := principal{ID: "ro", Name: "ro", Role: RoleReadOnly}
	admin := principal{ID: "admin", Name: "admin", Role: RoleAdmin}

	const stmt = "WITH c AS (SELECT 1 AS x) UPDATE t SET name = 'pwned' WHERE id = 1 RETURNING id"

	// Control: the statement is a real write that an admin may run, so the
	// assertions below are about the read-only role, not a broken statement.
	code, resp := postQueryAs(t, srv, admin, stmt)
	if code != http.StatusOK || !resp.Success {
		t.Fatalf("control: admin %q status=%d success=%v msg=%q; want success", stmt, code, resp.Success, resp.Message)
	}
	if got := rowNameForRouting(t, srv, "1"); got != "pwned" {
		t.Fatalf("control: admin %q did not write the row (name=%q); the statement is not exercising the write path", stmt, got)
	}
	if _, err := srv.db.Exec(context.Background(), "UPDATE t SET name = 'x' WHERE id = 1"); err != nil {
		t.Fatalf("restore: %v", err)
	}

	// The defect: a read-only principal runs the same write.
	code, resp = postQueryAs(t, srv, ro, stmt)
	if code != http.StatusForbidden {
		t.Fatalf("read-only %q status=%d body=%+v; want 403 — a read-only role must not modify data", stmt, code, resp)
	}
	if got := rowNameForRouting(t, srv, "1"); got != "x" {
		t.Fatalf("read-only %q modified the row (name=%q); the write must not execute", stmt, got)
	}

	// Control: a read-only CTE SELECT still works.
	code, resp = postQueryAs(t, srv, ro, "WITH c AS (SELECT 1 AS x) SELECT name FROM t")
	if code != http.StatusOK || !resp.Success {
		t.Fatalf("control: read-only CTE SELECT status=%d success=%v msg=%q; reads must keep working", code, resp.Success, resp.Message)
	}
}
