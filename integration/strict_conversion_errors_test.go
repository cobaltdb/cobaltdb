package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A strict data change fails on a conversion MySQL's strict mode makes an
// error (1292): 'abc' = 0 in a DELETE's WHERE, s + 1 over a row holding
// 'abc', CAST('5z' AS SIGNED) in VALUES. Every one was a warning, so
// `DELETE FROM w WHERE s = 0` deleted the 'abc' row ('abc' reads as 0)
// where MySQL refuses the statement and deletes nothing. INSERT IGNORE,
// non-strict sessions and queries keep the warning.
func TestStrictConversionErrors(t *testing.T) {
	memory, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = memory.Close() }()
	disk, err := engine.Open(filepath.Join(t.TempDir(), "conv.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	for name, db := range map[string]*engine.DB{"memory": memory, "disk": disk} {
		ctx := context.Background()
		reset := func() {
			mustExec(t, db, ctx, "DROP TABLE IF EXISTS w")
			mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, s VARCHAR(10), y INT)")
			mustExec(t, db, ctx, "INSERT INTO w VALUES (1, 'abc', 0), (2, '5x', 0), (3, '7', 0)")
		}
		state := func() string {
			return rowsToStr(t, db, ctx, "SELECT COUNT(*), SUM(y) FROM w")
		}
		for sql, want := range map[string]string{
			"DELETE FROM w WHERE s = 0":                             "Truncated incorrect DOUBLE value: 'abc'",
			"DELETE FROM w WHERE s IN (1, 2)":                       "Truncated incorrect DOUBLE value: 'abc'",
			"UPDATE w SET y = 1 WHERE s = 5":                        "Truncated incorrect DOUBLE value: 'abc'",
			"UPDATE w SET y = s + 1":                                "Truncated incorrect DOUBLE value: 'abc'",
			"UPDATE w SET y = 2 WHERE s BETWEEN 1 AND 3":            "Truncated incorrect DOUBLE value: 'abc'",
			"INSERT INTO w SELECT id + 10, s, y FROM w WHERE s = 0": "Truncated incorrect DOUBLE value: 'abc'",
			"INSERT INTO w VALUES (9, 'q', CAST('5z' AS SIGNED))":   "Truncated incorrect INTEGER value: '5z'",
			"INSERT INTO w VALUES (9, 'q', '3x' + 1)":               "Truncated incorrect DOUBLE value: '3x'",
		} {
			reset()
			_, err := db.Exec(ctx, sql)
			if err == nil || err.Error() != want {
				t.Errorf("%s: %s: err = %v, want %q", name, sql, err, want)
			}
			if got := state(); got != "3|0" {
				t.Errorf("%s: %s left %s, want the rows unchanged (3|0)", name, sql, got)
			}
		}

		// Allowed: IGNORE, rows the statement never reads, queries.
		reset()
		mustExec(t, db, ctx, "INSERT IGNORE INTO w VALUES (9, 'q', '3x' + 1)")
		mustExec(t, db, ctx, "UPDATE w SET y = 4 WHERE id = 3 AND s = 5")
		mustExec(t, db, ctx, "UPDATE w SET y = y + 1 WHERE s = '7'")
		if got, want := state(), "4|5"; got != want {
			t.Errorf("%s: after allowed statements %s, want %s", name, got, want)
		}
		if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM w WHERE s = 0"); got != "2" {
			t.Errorf("%s: SELECT ... WHERE s = 0 counted %s, want 2 (abc and q)", name, got)
		}

		// In a transaction the failing statement is undone, the others kept.
		reset()
		mustExec(t, db, ctx, "BEGIN")
		mustExec(t, db, ctx, "UPDATE w SET y = 5 WHERE id = 3")
		if _, err := db.Exec(ctx, "UPDATE w SET y = y + 100 WHERE s >= 5 OR id > 0"); err == nil {
			t.Errorf("%s: transaction UPDATE over 'abc' succeeded", name)
		}
		mustExec(t, db, ctx, "COMMIT")
		if got, want := state(), "3|5"; got != want {
			t.Errorf("%s: after the transaction %s, want %s", name, got, want)
		}

		// A non-strict session reads 'abc' as 0 with a warning, as MySQL does.
		reset()
		sess := engine.WithSession(context.Background(), engine.NewSession())
		mustExec(t, db, sess, "SET sql_mode = ''")
		mustExec(t, db, sess, "DELETE FROM w WHERE s = 0")
		if got, want := state(), "2|0"; got != want {
			t.Errorf("%s: non-strict DELETE left %s, want %s", name, got, want)
		}
		if w := rowsToStr(t, db, sess, "SHOW WARNINGS"); !strings.Contains(w, "Truncated incorrect DOUBLE value: 'abc'") {
			t.Errorf("%s: non-strict DELETE warnings: %s", name, w)
		}
	}
}
