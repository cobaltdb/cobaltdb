package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONConditionTruth pins MySQL's two readings of a JSON value as a
// condition: IF and CASE WHEN read it as a number (true 1; false, null,
// "x", arrays and objects 0), while WHERE, NOT and IS TRUE count every
// JSON value but the number 0 as true. IF(j) of a JSON true was 0 and
// j IS TRUE of a JSON column was 0 for false/null/"x"/[].
func TestJSONConditionTruth(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1,'false'),(2,'null'),(3,'"x"'),(4,'0'),(5,'[]'),(6,NULL),(7,'1'),(8,'true'),(9,'"12"')`)
	got := rowsToStr(t, db, ctx, "SELECT id, (j IS TRUE) + 0, IF(j, 'y', 'n'), CASE WHEN j THEN 'y' ELSE 'n' END FROM t ORDER BY id")
	want := "1|1|n|n;2|1|n|n;3|1|n|n;4|0|n|n;5|1|n|n;6|0|n|n;7|1|y|y;8|1|y|y;9|1|y|y"
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT IF(CAST('true' AS JSON), 1, 0), IF(CAST('[]' AS JSON), 1, 0), (CAST('false' AS JSON) IS TRUE) + 0"); got != "1|0|1" {
		t.Errorf("literals = %s", got)
	}
}
