package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONColumnOrder pins MySQL 8.4's order of JSON values: ORDER BY of
// a JSON column (base table, derived table and window ORDER BY) sorts by
// JSON type (null, numbers, strings, objects, arrays, booleans), scalars
// by value and objects and arrays by their size only; comparisons order
// two objects by size, then member by member. A base table's JSON column
// sorted by its stored text and window ORDER BY did too, and different
// objects compared neither less nor greater.
func TestJSONColumnOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jo (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO jo VALUES (1,'{"k":1,"a":[1,2]}'),(2,'{"k":"v"}'),(3,'{"b":1}'),(4,'{"a":0,"z":1,"q":2}'),(5,'{"a":5}'),(6,'[2]'),(7,'[1,5]'),(8,'[1]'),(9,'[0,0,0]'),(10,'3'),(11,'"s"'),(12,'true'),(13,'null')`)
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM jo ORDER BY j, id", "13;10;11;2;3;5;1;4;6;8;7;9;12"},
		{"SELECT id FROM jo ORDER BY j DESC, id", "12;9;7;6;8;4;1;2;3;5;11;10;13"},
		{"SELECT id FROM (SELECT id, j FROM jo) d ORDER BY j, id", "13;10;11;2;3;5;1;4;6;8;7;9;12"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY j, id) FROM jo ORDER BY id", "1|7;2|4;3|5;4|8;5|6;6|9;7|11;8|10;9|12;10|2;11|3;12|13;13|1"},
		{`SELECT id FROM jo WHERE j < CAST('{"b":1}' AS JSON) ORDER BY id`, "5;10;11;13"},
		{`SELECT id FROM jo WHERE j > CAST('[1,0]' AS JSON) ORDER BY id`, "6;7;12"},
		{`SELECT CAST('{"a":1}' AS JSON) < CAST('{"a":1,"b":2}' AS JSON), CAST('{"a":1}' AS JSON) < CAST('{"b":1}' AS JSON), CAST('{"b":1}' AS JSON) < CAST('{"a":1}' AS JSON)`, "true|true|false"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
