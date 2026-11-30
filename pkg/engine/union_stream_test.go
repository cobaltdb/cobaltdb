package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A derived UNION (distinct) reads its right side through a row sink into
// a hashed row set (catalog_union_stream.go). Every shape gives the rows
// of the full pass, in order: text/number columns (numbers become text,
// from each side's first non-NULL value, also when the right side starts
// with NULLs), DECIMAL scales, case-insensitive collations, nested and
// parenthesized set operations, a right side with ORDER BY/LIMIT,
// DISTINCT, GROUP BY or a subquery, CTEs, the union's own ORDER BY and
// LIMIT, and the column count error.
func TestDerivedUnionStreamsRightSide(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "u.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE a (id INT PRIMARY KEY, n INT, s VARCHAR(10) COLLATE utf8mb4_general_ci, d DECIMAL(6, 2))")
	exec("CREATE TABLE b (id INT PRIMARY KEY, n INT, s VARCHAR(10) COLLATE utf8mb4_general_ci, d DECIMAL(6, 2))")
	for _, tbl := range []string{"a", "b"} {
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", tbl)
		for i := 0; i < 2000; i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			n := fmt.Sprint(i % 300)
			if tbl == "b" && i < 40 {
				n = "NULL" // the right side's first values are NULL
			}
			s := []string{"'x'", "'X'", "'y'", "'1'", "'1.50'", "NULL"}[i%6]
			fmt.Fprintf(&sb, "(%d, %s, %s, %d.%02d)", i, n, s, i%9, (i*7)%100)
		}
		exec(sb.String())
	}
	queries := []string{
		"SELECT * FROM (SELECT n, s FROM a UNION SELECT n, s FROM b) u",
		"SELECT COUNT(*) FROM (SELECT * FROM a UNION SELECT * FROM b) u",
		"SELECT * FROM (SELECT s FROM a UNION SELECT s FROM b) u",
		"SELECT * FROM (SELECT s FROM a UNION SELECT n FROM b) u",
		"SELECT * FROM (SELECT n FROM a UNION SELECT s FROM b) u",
		"SELECT * FROM (SELECT s FROM a UNION SELECT d FROM b) u",
		"SELECT * FROM (SELECT d FROM a WHERE id < 50 UNION SELECT s FROM b) u",
		"SELECT * FROM (SELECT n FROM a UNION SELECT n FROM b UNION SELECT id FROM a WHERE id > 1990) u",
		"SELECT * FROM (SELECT n FROM a UNION (SELECT n FROM b UNION ALL SELECT 5000)) u",
		"SELECT * FROM (SELECT n FROM a UNION (SELECT n FROM b ORDER BY n DESC LIMIT 10)) u",
		"SELECT * FROM (SELECT s FROM a WHERE id < 10 UNION SELECT DISTINCT s FROM b) u",
		"SELECT * FROM (SELECT n FROM a WHERE id < 10 UNION SELECT n % 7 FROM b GROUP BY n % 7) u",
		"SELECT * FROM (SELECT n FROM a WHERE id < 10 UNION SELECT n FROM b WHERE n IN (SELECT n FROM a WHERE id < 30)) u",
		"SELECT * FROM (SELECT n, s FROM a UNION SELECT n, s FROM b ORDER BY s DESC, n LIMIT 25) u",
		"WITH c AS (SELECT s, d FROM a UNION SELECT s, d FROM b) SELECT * FROM c",
		"SELECT * FROM (SELECT 1.5 AS v UNION SELECT s FROM b WHERE id < 12) u",
		"SELECT * FROM (SELECT NULL AS v UNION SELECT n FROM b WHERE id < 50) u",
	}
	run := func() []string {
		var out []string
		for _, q := range queries {
			rows, err := db.Query(ctx, q)
			if err != nil {
				out = append(out, "error: "+err.Error())
				continue
			}
			var parts []string
			for _, r := range rows.rows {
				parts = append(parts, fmt.Sprintf("%v", r))
			}
			rows.Close()
			out = append(out, strings.Join(parts, ";"))
		}
		_, err := db.Query(ctx, "SELECT * FROM (SELECT n FROM a UNION SELECT n, s FROM b) u")
		out = append(out, fmt.Sprint(err))
		return out
	}
	streamed := run()
	restore := catalog.SetUnionStreaming(false)
	full := run()
	restore()
	if !strings.Contains(streamed[len(queries)], "different number of columns") {
		t.Errorf("column count mismatch: %s", streamed[len(queries)])
	}
	for i := range streamed {
		q := "column count"
		if i < len(queries) {
			q = queries[i]
		}
		if streamed[i] != full[i] {
			t.Errorf("%s:\nstreamed %.300s\nfull     %.300s", q, streamed[i], full[i])
		}
		if i < len(queries) && (strings.HasPrefix(streamed[i], "error") || streamed[i] == "") {
			t.Errorf("%s: %.200s", q, streamed[i])
		}
	}
}
