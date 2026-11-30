package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// INSERT ... SELECT inserts its query's rows as they are read when the
// query does not read the target (catalog_insert_select_stream.go): the
// rows, their conversions to the target's types, warnings and row numbers,
// errors and the statement's atomicity must be those of the full read.
func TestInsertSelectStreamingMatchesFullRead(t *testing.T) {
	run := func(stream bool) []string {
		defer catalog.SetInsertSelectStreaming(stream)()
		db, err := engine.Open(filepath.Join(t.TempDir(), "is.db"), engine.DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		sess := engine.WithSession(context.Background(), engine.NewSession())
		mustExec(t, db, sess, "CREATE TABLE src (id INT PRIMARY KEY, g INT, d DECIMAL(8,2), j JSON, dt DATETIME, s VARCHAR(30))")
		for i := 1; i <= 5000; i += 1000 {
			var sb strings.Builder
			sb.WriteString("INSERT INTO src VALUES ")
			for k := i; k < i+1000; k++ {
				if k > i {
					sb.WriteString(",")
				}
				fmt.Fprintf(&sb, "(%d, %d, %d.%02d, '{\"a\": %d, \"b\": \"x%d\"}', '2024-01-%02d 10:%02d:00', 'text %d')", k, k%7, k%1000, k%100, k, k, k%28+1, k%60, k)
			}
			mustExec(t, db, sess, sb.String())
		}
		mustExec(t, db, sess, "CREATE TABLE dst (id INT PRIMARY KEY, g INT, d VARCHAR(20), a VARCHAR(20), b VARCHAR(20), dt BIGINT, s VARCHAR(8))")
		mustExec(t, db, sess, "CREATE VIEW dv AS SELECT id, g FROM dst")
		var out []string
		step := func(q string) {
			_, err := db.Exec(sess, q)
			out = append(out, fmt.Sprintf("%s => err=%v | %s | warnings: %s", q, err != nil,
				rowsToStr(t, db, sess, "SELECT COUNT(*), SUM(id), SUM(g), MIN(d), MAX(a), MAX(b), SUM(dt) FROM dst"),
				rowsToStr(t, db, sess, "SHOW WARNINGS")))
		}
		step("INSERT INTO dst (id, g, d, a, b, dt) SELECT id, g, d, j->'$.a', j->'$.b', dt FROM src WHERE id <= 3000")
		step("INSERT INTO dst (id, g) SELECT id + 10000, g FROM src WHERE g = 3 LIMIT 100 OFFSET 7")
		step("INSERT INTO dst (id, g) SELECT id + 20000, g FROM src ORDER BY g, id DESC LIMIT 50")
		step("INSERT INTO dst (id, g) SELECT s1.id + 30000, s2.g FROM src s1 JOIN src s2 ON s2.id = s1.id + 1 WHERE s1.id < 200")
		step("INSERT INTO dst (id, g) SELECT id + 40000, g FROM dst WHERE id < 100")
		step("INSERT INTO dst (id, g) SELECT id + 50000, g FROM dv WHERE id < 50")
		step("INSERT IGNORE INTO dst (id, g) SELECT id, g FROM src WHERE id BETWEEN 2990 AND 3010")
		step("INSERT INTO dst (id, g) SELECT id, g FROM src WHERE id BETWEEN 3500 AND 4500 OR id = 1")
		mustExec(t, db, sess, "SET sql_mode = ''")
		step("INSERT INTO dst (id, s) SELECT id + 60000, s FROM src WHERE id > 4000")
		mustExec(t, db, sess, "BEGIN")
		mustExec(t, db, sess, "UPDATE src SET g = 99 WHERE id % 500 = 0")
		mustExec(t, db, sess, "INSERT INTO src (id, g) VALUES (9999, 5)")
		step("INSERT INTO dst (id, g) SELECT id + 70000, g FROM src WHERE g IN (5, 99)")
		mustExec(t, db, sess, "COMMIT")
		return out
	}
	before := catalog.InsertSelectStreamedBatches()
	streamed := run(true)
	if n := catalog.InsertSelectStreamedBatches() - before; n < 5 {
		t.Fatalf("%d batches streamed, want the plain copies to stream", n)
	}
	full := run(false)
	for i := range full {
		if streamed[i] != full[i] {
			t.Errorf("step %d differs:\nstreamed: %.400s\nfull:     %.400s", i, streamed[i], full[i])
		}
	}
}
