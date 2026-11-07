package catalog

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Earlier versions keyed a row of an INTEGER primary key written as a
// string ('7') under the text key "S:7"; lookups by the key missed it.
// CHECK TABLE reports such rows and REINDEX moves them to the number's
// key, after which DELETE ... WHERE id = 7 finds the row.
func TestReindexMovesTextKeyedNumericPrimaryKeyRows(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "pkr (id INTEGER PRIMARY KEY, v INTEGER)")
	if _, _, err := c.Insert(context.Background(), buildInsertForTest("pkr", []int64{7}), nil); err != nil {
		t.Fatal(err)
	}
	// Recreate the old layout: the row under "S:7".
	tree := c.tableTrees["pkr"]
	numKey := []byte(formatKey(7))
	data, err := tree.Get(numKey)
	if err != nil || data == nil {
		t.Fatalf("seed row: %v", err)
	}
	if err := tree.Put([]byte("S:7"), append([]byte(nil), data...)); err != nil {
		t.Fatal(err)
	}
	if err := tree.Delete(numKey); err != nil {
		t.Fatal(err)
	}
	problems, err := c.CheckTable("pkr")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "REPAIR TABLE") {
		t.Fatalf("CHECK TABLE problems = %v", problems)
	}
	if err := c.Reindex("pkr"); err != nil {
		t.Fatal(err)
	}
	if problems, err := c.CheckTable("pkr"); err != nil || len(problems) != 0 {
		t.Fatalf("after REINDEX: %v, %v", problems, err)
	}
	where := &query.BinaryExpr{Left: &query.Identifier{Name: "id"}, Operator: query.TokenEq, Right: &query.NumberLiteral{Value: 7, Raw: "7"}}
	if _, n, err := c.Delete(context.Background(), &query.DeleteStmt{Table: "pkr", Where: where}, nil); err != nil || n != 1 {
		t.Fatalf("DELETE WHERE id = 7 after REINDEX: n=%d err=%v", n, err)
	}
}
