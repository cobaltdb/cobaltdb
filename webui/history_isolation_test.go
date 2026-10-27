package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Query history and saved queries were global: a read-only token restricted
// to one table got 403 selecting a sensitive table, yet read the admin's
// INSERT literal for that table through /api/history (F05). Records are now
// scoped to their owner; admins still see everything.
func TestHistoryAndSavedQueriesAreScopedToOwner(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := newAuthedServer(t)
	s.db = db
	s.tokens.addWithID("admin", "admin-token", "admin", RoleAdmin, 0, nil)
	s.tokens.addWithID("reader", "reader-token", "reader", RoleReadOnly, 0, []string{"public"})
	if _, err := db.Exec(context.Background(), "CREATE TABLE secret (value TEXT)"); err != nil {
		t.Fatal(err)
	}
	do := func(method, path, token, body string, h http.HandlerFunc) *httptest.ResponseRecorder {
		t.Helper()
		var req *http.Request
		if body != "" {
			req = httptest.NewRequest(method, path, strings.NewReader(body))
		} else {
			req = httptest.NewRequest(method, path, nil)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		s.authMiddleware(h).ServeHTTP(rec, req)
		return rec
	}

	ar := do("POST", "/api/query", "admin-token", `{"query":"INSERT INTO secret VALUES ('sensitive-api-key-123')"}`, s.handleQuery)
	var resp QueryResponse
	if err := json.Unmarshal(ar.Body.Bytes(), &resp); err != nil || !resp.Success {
		t.Fatalf("admin insert: %s %v", ar.Body, err)
	}
	if rec := do("POST", "/api/saved-queries", "admin-token", `{"name":"seed","query":"INSERT INTO secret VALUES ('sensitive-api-key-123')"}`, s.handleSavedQueries); rec.Code != http.StatusOK {
		t.Fatalf("admin save: %d %s", rec.Code, rec.Body)
	}

	for _, probe := range []struct {
		path string
		h    http.HandlerFunc
	}{
		{"/api/history", s.handleHistory},
		{"/api/saved-queries", s.handleSavedQueries},
		{"/api/saved-queries/seed", s.handleSavedQuery},
		{"/api/saved-queries/export", s.handleExportSavedQueries},
	} {
		rec := do("GET", probe.path, "reader-token", "", probe.h)
		if strings.Contains(rec.Body.String(), "sensitive-api-key-123") {
			t.Errorf("restricted reader read the admin's literal via %s: %s", probe.path, rec.Body)
		}
	}
	if rec := do("DELETE", "/api/saved-queries/seed", "reader-token", "", s.handleSavedQuery); rec.Code == http.StatusOK {
		t.Error("reader deleted the admin's saved query")
	}
	if rec := do("POST", "/api/saved-queries", "reader-token", `{"name":"seed","query":"SELECT 1"}`, s.handleSavedQueries); rec.Code != http.StatusForbidden {
		t.Errorf("reader overwrote the admin's saved query: status %d", rec.Code)
	}

	// The admin still sees its own records.
	if rec := do("GET", "/api/history", "admin-token", "", s.handleHistory); !strings.Contains(rec.Body.String(), "sensitive-api-key-123") {
		t.Errorf("admin lost its own history: %s", rec.Body)
	}
}
