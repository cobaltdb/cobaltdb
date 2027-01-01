package engine

import (
	"context"
	"errors"
	"testing"
)

func digestQueryRows(t *testing.T, db *DB, ctx context.Context, sql string) [][]interface{} {
	t.Helper()
	rows, err := db.Query(ctx, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	defer rows.Close()
	var out [][]interface{}
	for rows.Next() {
		vals := make([]interface{}, len(rows.Columns()))
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out = append(out, vals)
	}
	return out
}

// TestStatementDigestSummary checks performance_schema's
// events_statements_summary_by_digest: one row per schema and digest
// with MySQL's DIGEST, counts, errors, warnings, rows, a sample and
// quantiles; TRUNCATE TABLE empties it.
func TestStatementDigestSummary(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetDoubleQuotedStrings(true)
	sess.SetSystemVariable("DATABASE", "shop")
	ctx := WithSession(context.Background(), sess)
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, s TEXT)",
		"INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		"TRUNCATE TABLE performance_schema.events_statements_summary_by_digest",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{"SELECT * FROM t WHERE id = 1", "SELECT * FROM t WHERE id = 2", "SELECT * FROM t WHERE id > 0", "SELECT 1/0"} {
		digestQueryRows(t, db, ctx, q)
	}
	if _, err := db.Query(ctx, "SELECT * FROM nosuch"); err == nil {
		t.Fatal("SELECT of a missing table succeeded")
	}
	if _, err := db.Exec(ctx, "UPDATE t SET s = 'z' WHERE id < 3"); err != nil {
		t.Fatal(err)
	}
	got := map[string][]interface{}{}
	for _, r := range digestQueryRows(t, db, ctx, `SELECT DIGEST_TEXT, SCHEMA_NAME, DIGEST, COUNT_STAR, SUM_ERRORS, SUM_WARNINGS,
		SUM_ROWS_SENT, SUM_ROWS_AFFECTED, QUERY_SAMPLE_TEXT, MIN_TIMER_WAIT <= MAX_TIMER_WAIT, QUANTILE_95 >= MAX_TIMER_WAIT
		FROM performance_schema.events_statements_summary_by_digest`) {
		got[r[0].(string)] = r[1:]
	}
	sel := got["SELECT * FROM `t` WHERE `id` = ?"]
	if sel == nil {
		t.Fatalf("no row for the point SELECT: %v", got)
	}
	// MySQL 8.4's digest of SELECT * FROM t WHERE id = 1.
	if sel[0] != "shop" || sel[1] != "164f54dedd2037382466cc03ac8b2a705549038e72b8a152a29ca3fed7387ab7" {
		t.Fatalf("schema/digest: %v", sel[:2])
	}
	if n, _ := sel[2].(uint64); n != 2 {
		t.Fatalf("COUNT_STAR %v", sel[2])
	}
	if sent, _ := sel[5].(uint64); sent != 2 {
		t.Fatalf("SUM_ROWS_SENT %v", sel[5])
	}
	if sel[7] != "SELECT * FROM t WHERE id = 1" && sel[7] != "SELECT * FROM t WHERE id = 2" {
		t.Fatalf("sample %v", sel[7])
	}
	if !truthy(sel[8]) || !truthy(sel[9]) {
		t.Fatalf("timers: min <= max %v, q95 >= max %v", sel[8], sel[9])
	}
	if r := got["SELECT * FROM `t` WHERE `id` > ?"]; r == nil || r[5] != uint64(3) {
		t.Fatalf("range SELECT row %v", r)
	}
	if r := got["SELECT ? / ?"]; r == nil || r[4] != uint64(1) {
		t.Fatalf("1/0 warnings %v", r)
	}
	if r := got["SELECT * FROM `nosuch`"]; r == nil || r[3] != uint64(1) {
		t.Fatalf("failed SELECT errors %v", r)
	}
	if r := got["UPDATE `t` SET `s` = ? WHERE `id` < ?"]; r == nil || r[6] != uint64(2) {
		t.Fatalf("UPDATE rows affected %v", r)
	}
	if got["TRUNCATE TABLE `performance_schema` . `events_statements_summary_by_digest`"] == nil {
		t.Fatalf("the TRUNCATE itself is counted after it: %v", got)
	}
	if _, ok := got["CREATE TABLE `t` ( `id` INTEGER PRIMARY KEY , `s` TEXT )"]; ok {
		t.Fatal("TRUNCATE kept older digests")
	}

	// Every digest has 450 histogram buckets; the global histogram too.
	rows := digestQueryRows(t, db, ctx, `SELECT COUNT(*), SUM(COUNT_BUCKET) FROM performance_schema.events_statements_histogram_by_digest
		WHERE DIGEST = '164f54dedd2037382466cc03ac8b2a705549038e72b8a152a29ca3fed7387ab7'`)
	if !digestIntIs(rows[0][0], 450) || !digestIntIs(rows[0][1], 2) {
		t.Fatalf("histogram by digest: %v", rows)
	}
	rows = digestQueryRows(t, db, ctx, `SELECT BUCKET_TIMER_LOW, BUCKET_TIMER_HIGH FROM performance_schema.events_statements_histogram_global WHERE BUCKET_NUMBER IN (1, 2)`)
	if len(rows) != 2 || !digestIntIs(rows[0][0], 10000000) || !digestIntIs(rows[0][1], 10471285) || !digestIntIs(rows[1][1], 10964781) {
		t.Fatalf("bucket bounds: %v", rows)
	}
	if _, err := db.Exec(ctx, "TRUNCATE TABLE performance_schema.events_statements_histogram_global"); err != nil {
		t.Fatal(err)
	}
	rows = digestQueryRows(t, db, ctx, `SELECT SUM(COUNT_BUCKET) FROM performance_schema.events_statements_histogram_global`)
	if !digestIntIs(rows[0][0], 1) { // the TRUNCATE itself
		t.Fatalf("global histogram after TRUNCATE: %v", rows)
	}

	// Tables MySQL does not truncate.
	var coded *CodedError
	if _, err := db.Exec(ctx, "TRUNCATE TABLE performance_schema.threads"); !errors.As(err, &coded) || coded.Code != 1142 {
		t.Fatalf("TRUNCATE threads: %v", err)
	}
	if _, err := db.Exec(ctx, "TRUNCATE TABLE performance_schema.accounts"); err != nil {
		t.Fatalf("TRUNCATE accounts: %v", err)
	}
	if _, err := db.Exec(ctx, "TRUNCATE TABLE information_schema.tables"); !errors.As(err, &coded) || coded.Code != 1044 {
		t.Fatalf("TRUNCATE information_schema.tables: %v", err)
	}
}

// TestStatementDigestOverflow counts digests past the table's size in one
// row whose SCHEMA_NAME and DIGEST are NULL.
func TestStatementDigestOverflow(t *testing.T) {
	old := digestTableSize
	digestTableSize = 2
	defer func() { digestTableSize = old }()
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{"SELECT 1", "SELECT 1, 2 FROM DUAL WHERE 1 = 1", "SELECT 'x' AS a", "SELECT 'y' AS b"} {
		digestQueryRows(t, db, ctx, q)
	}
	rows := digestQueryRows(t, db, ctx, `SELECT DIGEST, COUNT_STAR FROM performance_schema.events_statements_summary_by_digest WHERE DIGEST IS NULL`)
	if len(rows) != 1 || rows[0][1] != uint64(2) {
		t.Fatalf("overflow row: %v", rows)
	}
}

// TestStatementDigestFunctions checks STATEMENT_DIGEST and
// STATEMENT_DIGEST_TEXT against MySQL 8.4's answers.
func TestStatementDigestFunctions(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	rows := digestQueryRows(t, db, ctx, `SELECT STATEMENT_DIGEST('select 1'), STATEMENT_DIGEST_TEXT('select a, b from t where id in (1,2,3) and s = ''x'''), STATEMENT_DIGEST(NULL)`)
	if rows[0][0] != "d1b44b0c19af710b5a679907e284acd2ddc285201794bc69a2389d77baedddae" ||
		rows[0][1] != "SELECT `a` , `b` FROM `t` WHERE `id` IN (...) AND `s` = ?" || rows[0][2] != nil {
		t.Fatalf("got %v", rows)
	}
	for sql, want := range map[string]string{
		"SELECT STATEMENT_DIGEST('select 1; select 2')": `Could not parse argument to digest function: "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'select 2' at line 1".`,
		"SELECT STATEMENT_DIGEST('')":                   `Could not parse argument to digest function: "Query was empty".`,
	} {
		if _, err := db.Query(ctx, sql); err == nil || err.Error() != want {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func truthy(v interface{}) bool {
	switch x := v.(type) {
	case int64:
		return x != 0
	case bool:
		return x
	case float64:
		return x != 0
	}
	return false
}

func digestIntIs(v interface{}, want int64) bool {
	switch x := v.(type) {
	case int64:
		return x == want
	case uint64:
		return x == uint64(want)
	case float64:
		return x == float64(want)
	}
	return false
}
