package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestExplainFormats pins EXPLAIN FORMAT=JSON and FORMAT=TREE (and EXPLAIN
// ANALYZE, a tree) in MySQL sessions: they answered with the traditional
// table, which DBeaver's and Workbench's visual plans could not read. The
// JSON has MySQL 8.4's layout (query_block, table / nested_loop, the
// access type, key and ref of the traditional rows); the tree names each
// table's access path.
func TestExplainFormats(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	sess.SetMySQLExplain(true)
	ctx := engine.WithSession(context.Background(), sess)
	mustExec(t, db, ctx, "CREATE TABLE ex1 (id INT PRIMARY KEY, a INT, b VARCHAR(10), KEY ka (a))")
	plan := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		if cols := rows.Columns(); len(cols) != 1 || cols[0] != "EXPLAIN" {
			t.Fatalf("%s: columns %v, want [EXPLAIN]", q, cols)
		}
		var s string
		if !rows.Next() || rows.Scan(&s) != nil {
			t.Fatalf("%s: no plan", q)
		}
		return s
	}
	var doc struct {
		QueryBlock struct {
			SelectID int `json:"select_id"`
			Table    struct {
				TableName  string   `json:"table_name"`
				AccessType string   `json:"access_type"`
				Key        string   `json:"key"`
				Ref        []string `json:"ref"`
			} `json:"table"`
			NestedLoop []struct {
				Table struct {
					TableName  string `json:"table_name"`
					AccessType string `json:"access_type"`
					Key        string `json:"key"`
				} `json:"table"`
			} `json:"nested_loop"`
		} `json:"query_block"`
	}
	if err := json.Unmarshal([]byte(plan("EXPLAIN FORMAT=JSON SELECT * FROM ex1 WHERE a = 5")), &doc); err != nil {
		t.Fatal(err)
	}
	if tb := doc.QueryBlock.Table; doc.QueryBlock.SelectID != 1 || tb.TableName != "ex1" || tb.AccessType != "ref" || tb.Key != "ka" || len(tb.Ref) != 1 || tb.Ref[0] != "const" {
		t.Errorf("single-table JSON plan: %+v", doc.QueryBlock)
	}
	doc.QueryBlock.Table.TableName = ""
	if err := json.Unmarshal([]byte(plan("EXPLAIN FORMAT=JSON SELECT e.id FROM ex1 e JOIN ex1 f ON f.id = e.a")), &doc); err != nil {
		t.Fatal(err)
	}
	if nl := doc.QueryBlock.NestedLoop; len(nl) != 2 || nl[0].Table.TableName != "e" || nl[1].Table.TableName != "f" || nl[1].Table.AccessType != "eq_ref" || nl[1].Table.Key != "PRIMARY" {
		t.Errorf("join JSON plan: %+v", doc.QueryBlock.NestedLoop)
	}
	for q, want := range map[string]string{
		"EXPLAIN FORMAT=TREE SELECT * FROM ex1 WHERE a = 5":                   "-> Index lookup on ex1 using ka  (cost=",
		"EXPLAIN FORMAT = TREE SELECT * FROM ex1 WHERE b = 'x'":               "-> Filter: (b = 'x')  (cost=",
		"EXPLAIN ANALYZE SELECT e.id FROM ex1 e JOIN ex1 f ON f.id = e.a":     "-> Nested loop inner join",
		"EXPLAIN FORMAT=TREE SELECT e.id FROM ex1 e JOIN ex1 f ON f.id = e.a": "    -> Single-row index lookup on f using PRIMARY",
	} {
		if got := plan(q); !strings.Contains(got, want) {
			t.Errorf("%s:\n%s\nwant it to contain %q", q, got, want)
		}
	}
}
