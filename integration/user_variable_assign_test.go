package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SELECT @v := expr was a parse error, so legacy row-number and
// running-total queries and `SELECT @m := MAX(id)` failed. The expected
// results are MySQL 8.4's.
func TestUserVariableAssignmentInSelect(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE uv (id INT PRIMARY KEY, amt INT, v TEXT)")
	mustExec(t, db, ctx, "INSERT INTO uv VALUES (1,10,'a'),(2,20,'b'),(3,5,'c')")

	for _, tc := range []struct{ sql, want string }{
		{"SELECT @r := @r + 1 AS rn, uv.v FROM uv, (SELECT @r := 0) init ORDER BY uv.id", "1|a;2|b;3|c"},
		{"SELECT @m := MAX(id) FROM uv", "3"},
		{"SELECT v FROM uv WHERE id = @m", "c"},
		{"SET @s = 0", ""},
		{"SELECT id, @s := @s + amt AS running FROM uv ORDER BY id", "1|10;2|30;3|35"},
		{"SELECT @s", "35"},
		{"SELECT @x := 5, @x + 1", "5|6"},
		{"SET @c = 0", ""},
		{"SELECT @c := @c + 1 FROM uv WHERE id = 1", "1"},
		{"SELECT @c := @c + 1 FROM uv WHERE id = 1", "2"},
		{"SELECT @u := 'txt', @u IS NULL, @nn := NULL", "txt|false|NULL"},
		{"SELECT COUNT(*), @k := COUNT(*) * 2 FROM uv", "3|6"},
		{"SELECT @k", "6"},
	} {
		if strings.HasPrefix(tc.sql, "SET") {
			mustExec(t, db, ctx, tc.sql)
			continue
		}
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	rows, err := db.Query(ctx, "SELECT @m := MAX(id) FROM uv")
	if err != nil {
		t.Fatal(err)
	}
	if cols := rows.Columns(); len(cols) != 1 || cols[0] != "@m := MAX(id)" {
		t.Errorf("column name %q, want MySQL's \"@m := MAX(id)\"", cols)
	}
	_ = rows.Close()
}

// Row numbers must follow the scan one row at a time: a table past the
// parallel threshold used to be split across workers, which would number
// rows out of order.
func TestUserVariableRowNumbersOnLargeTable(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background() // no session: the statement keeps its own variables
	mustExec(t, db, ctx, "CREATE TABLE big (id INTEGER PRIMARY KEY, g INTEGER)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO big VALUES ")
	const n = 3000
	for i := 1; i <= n; i++ {
		if i > 1 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, %d)", i, i%7)
	}
	mustExec(t, db, ctx, sb.String())

	for run := 0; run < 2; run++ { // a cached AST would keep counting
		rows, err := db.Query(ctx, "SELECT id, @r := @r + 1 FROM big, (SELECT @r := 0) init WHERE g >= 0")
		if err != nil {
			t.Fatal(err)
		}
		seen := make(map[int64]bool, n)
		for rows.Next() {
			var id, rn int64
			if err := rows.Scan(&id, &rn); err != nil {
				t.Fatal(err)
			}
			if rn < 1 || rn > n || seen[rn] {
				t.Fatalf("run %d: row number %d repeated or out of range", run, rn)
			}
			seen[rn] = true
		}
		_ = rows.Close()
		if len(seen) != n {
			t.Fatalf("run %d: %d row numbers, want %d", run, len(seen), n)
		}
	}

	// A single-table scan past the parallel threshold numbers rows in order.
	sctx := engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, sctx, "SET @q = 0")
	got := rowsToStr(t, db, sctx, "SELECT COUNT(*) FROM (SELECT id, @q := @q + 1 AS rn FROM big) x WHERE rn = id")
	if got != fmt.Sprint(n) {
		t.Fatalf("rows numbered in scan order: %s, want %d", got, n)
	}
	mustExec(t, db, sctx, "SET @q = 0")
	rows, err := db.Query(sctx, "SELECT id, @q := @q + 1 FROM big WHERE g >= 0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id, rn int64
		if err := rows.Scan(&id, &rn); err != nil {
			t.Fatal(err)
		}
		if id != rn {
			t.Fatalf("row %d numbered %d", id, rn)
		}
	}

	// With buffered writes in a transaction the scan is split across
	// workers (the parallel path), which must not run assignments.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(ctx, "INSERT INTO big VALUES (3001, 0)"); err != nil {
		t.Fatal(err)
	}
	txRows, err := tx.Query(ctx, "SELECT id, @t := COALESCE(@t, 0) + 1 FROM big WHERE g >= 0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txRows.Close() }()
	prev := int64(0)
	for txRows.Next() {
		var id, rn int64
		if err := txRows.Scan(&id, &rn); err != nil {
			t.Fatal(err)
		}
		if rn != prev+1 {
			t.Fatalf("in a transaction row %d numbered %d after %d", id, rn, prev)
		}
		prev = rn
	}
	if prev != n+1 {
		t.Fatalf("in a transaction %d rows numbered, want %d", prev, n+1)
	}
}

// Inside a transaction (Tx.Query parses through the statement cache) an
// assignment still runs per execution.
func TestUserVariableAssignmentInTransaction(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tv (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "INSERT INTO tv VALUES (1),(2)")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	for run := 0; run < 2; run++ {
		rows, err := tx.Query(ctx, "SELECT @n := COALESCE(@n, 0) + id FROM tv ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		var out []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
		}
		_ = rows.Close()
		if fmt.Sprint(out) != "[1 3]" {
			t.Fatalf("run %d: %v, want [1 3]", run, out)
		}
	}
}

// Statements that are copied before they run (join reordering, CTE
// inlining, parenthesized joins) used to panic copying the variable store,
// or would have assigned a copy of it.
func TestUserVariableAssignmentInCopiedStatements(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, sql := range []string{
		"CREATE TABLE ja (id INTEGER PRIMARY KEY)",
		"CREATE TABLE jb (id INTEGER PRIMARY KEY, aid INTEGER)",
		"CREATE TABLE jc (id INTEGER PRIMARY KEY, bid INTEGER)",
		"INSERT INTO ja VALUES (1),(2)",
		"INSERT INTO jb VALUES (1,1),(2,2)",
		"INSERT INTO jc VALUES (1,1)",
	} {
		mustExec(t, db, ctx, sql)
	}
	for _, tc := range []struct{ name, sql string }{
		{"inner join", "SELECT @v1 := COALESCE(@v1, 0) + 1, ja.id FROM ja INNER JOIN jb ON jb.aid = ja.id ORDER BY ja.id"},
		{"cte", "WITH x AS (SELECT id FROM ja) SELECT @v2 := COALESCE(@v2, 0) + 1, id FROM x ORDER BY id"},
		{"join group", "SELECT @v3 := COALESCE(@v3, 0) + 1, ja.id FROM ja LEFT JOIN (jb JOIN jc ON jc.bid = jb.id) ON jb.aid = ja.id ORDER BY ja.id"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != "1|1;2|2" {
			t.Errorf("%s: %q, want 1|1;2|2", tc.name, got)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT @v1, @v2, @v3"); got != "2|2|2" {
		t.Errorf("session variables after the statements: %q, want 2|2|2", got)
	}
}

// The MySQL server checks COM_STMT_PREPARE statements with ParseStrict,
// which rejected assignments, so mysql2's execute() failed.
func TestUserVariableAssignmentParsesStrict(t *testing.T) {
	if _, err := query.ParseStrict("SELECT @r := @r + 1 AS rn, id FROM t ORDER BY id"); err != nil {
		t.Fatal(err)
	}
}
