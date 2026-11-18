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

// An INSERT leaving out a primary key with a DEFAULT used to key the row
// by a generated number while it held the default (a = 0 under key 1).
// CHECK TABLE reports such a row and REINDEX moves it under its value's
// key, after which a row with a = 1 can be inserted.
func TestReindexMovesNumberKeyedRowsToTheirValue(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "pkd (id INTEGER PRIMARY KEY, v INTEGER)")
	if _, _, err := c.Insert(context.Background(), buildInsertForTest("pkd", []int64{0}), nil); err != nil {
		t.Fatal(err)
	}
	// Recreate the old layout: the row with id 0 under key 1.
	tree := c.tableTrees["pkd"]
	zeroKey := []byte(formatKey(0))
	data, err := tree.Get(zeroKey)
	if err != nil || data == nil {
		t.Fatalf("seed row: %v", err)
	}
	if err := tree.Put([]byte(formatKey(1)), append([]byte(nil), data...)); err != nil {
		t.Fatal(err)
	}
	if err := tree.Delete(zeroKey); err != nil {
		t.Fatal(err)
	}
	problems, err := c.CheckTable("pkd")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "REPAIR TABLE") {
		t.Fatalf("CHECK TABLE problems = %v", problems)
	}
	if err := c.Reindex("pkd"); err != nil {
		t.Fatal(err)
	}
	if problems, err := c.CheckTable("pkd"); err != nil || len(problems) != 0 {
		t.Fatalf("after REINDEX: %v, %v", problems, err)
	}
	if _, _, err := c.Insert(context.Background(), buildInsertForTest("pkd", []int64{1}), nil); err != nil {
		t.Fatalf("INSERT id = 1 after REINDEX: %v", err)
	}
}

// Earlier versions keyed a row of a text primary key given NULL (or left
// out) by a generated number while the row held it as text ('1' under key
// 1): WHERE k = '1' missed the row and CHECK TABLE said OK. CHECK TABLE
// reports such a row and REINDEX moves it to "S:" + its value.
func TestReindexMovesNumberKeyedTextPrimaryKeyRows(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "pkt (k VARCHAR(5) PRIMARY KEY, v INTEGER)")
	stmt, err := query.Parse("INSERT INTO pkt VALUES ('1', 10), ('x', 20)")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Insert(context.Background(), stmt.(*query.InsertStmt), nil); err != nil {
		t.Fatal(err)
	}
	// Recreate the old layout: the row with k '1' under the number key 1.
	tree := c.tableTrees["pkt"]
	data, err := tree.Get([]byte("S:1"))
	if err != nil || data == nil {
		t.Fatalf("seed row: %v", err)
	}
	if err := tree.Put([]byte(formatKey(1)), append([]byte(nil), data...)); err != nil {
		t.Fatal(err)
	}
	if err := tree.Delete([]byte("S:1")); err != nil {
		t.Fatal(err)
	}
	problems, err := c.CheckTable("pkt")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], `"S:1"`) {
		t.Fatalf("CHECK TABLE problems = %v", problems)
	}
	if err := c.Reindex("pkt"); err != nil {
		t.Fatal(err)
	}
	if problems, err := c.CheckTable("pkt"); err != nil || len(problems) != 0 {
		t.Fatalf("after REINDEX: %v, %v", problems, err)
	}
	if got, err := tree.Get([]byte("S:1")); err != nil || got == nil {
		t.Fatalf("row not under S:1 after REINDEX: %v", err)
	}
}
