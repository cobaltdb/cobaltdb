package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// What Atlas's schema inspection reads, compared with MySQL 8.4 for the
// same schema: information_schema.COLUMNS lacked SRS_ID (Atlas's query
// failed), CHECK_CLAUSE and GENERATION_EXPRESSION (and SHOW CREATE TABLE)
// wrote column names without MySQL's backticks, and a BIT default read
// (X'05') where MySQL has b'101'. With these, Atlas's inspection output and
// schema diff are identical for MySQL and CobaltDB. The texts are in
// MySQL's canonical form (lower-case functions and operators, charset
// introducers, quotes backslash-escaped in information_schema).
func TestAtlasInspectionQueries(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE cust (id INT PRIMARY KEY, balance DECIMAL(12,2), `order` INT, CONSTRAINT chk_bal CHECK (balance >= 0 AND `order` > 0))",
		"CREATE TABLE item (qty INT NOT NULL DEFAULT 1, total DECIMAL(12,2) AS (qty * 2) STORED, flags BIT(3) DEFAULT b'101', up VARCHAR(10) AS (UPPER(CONCAT('a', qty))) STORED)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_NAME = 'chk_bal'", "((`balance` >= 0) and (`order` > 0))"},
		{"SELECT COLUMN_NAME, GENERATION_EXPRESSION, COLUMN_DEFAULT, SRS_ID FROM information_schema.COLUMNS WHERE TABLE_NAME = 'item' ORDER BY ORDINAL_POSITION",
			"qty||1|NULL;total|(`qty` * 2)|NULL|NULL;flags||b'101'|NULL;up|upper(concat(_utf8mb4\\'a\\',`qty`))|NULL|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE item") + rowsToStr(t, db, ctx, "SHOW CREATE TABLE cust")
	for _, want := range []string{"GENERATED ALWAYS AS ((`qty` * 2)) STORED", "`flags` bit(3) DEFAULT b'101'", "CHECK (((`balance` >= 0) and (`order` > 0)))"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, show)
		}
	}
	// The texts load back.
	for _, table := range []string{"item", "cust"} {
		text := strings.SplitN(rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table), "|", 2)[1]
		if _, err := db.Exec(ctx, "DROP TABLE "+table); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, text); err != nil {
			t.Fatalf("recreating %s from %s: %v", table, text, err)
		}
		if again := strings.SplitN(rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table), "|", 2)[1]; again != text {
			t.Errorf("%s changed after a round trip:\n%s\n%s", table, text, again)
		}
	}
}

// A prepared SELECT that fails reports its own error. The server fell back
// to executing it as a statement and answered "unsupported statement type:
// *query.SelectStmt", which hid the real error from Atlas (an unknown
// information_schema column).
func TestPreparedReadReportsItsError(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	_, err = db.QueryContext(ctx, "SELECT `TABLE_NAME`, `nope` FROM `INFORMATION_SCHEMA`.`COLUMNS` WHERE `TABLE_SCHEMA` = ? AND `TABLE_NAME` IN (?, ?) ORDER BY `ORDINAL_POSITION`", "x", "t", "u")
	if err == nil || !strings.Contains(err.Error(), "Unknown column 'nope'") {
		t.Fatalf("error %v, want MySQL's unknown column error", err)
	}
}

// An unknown column is an error whether or not a row is read: with no row
// to evaluate (an empty table, an information_schema filter matching
// nothing) `WHERE nope = 1` returned no rows and COUNT(nope) 0, where
// MySQL fails with 1054.
func TestUnknownColumnWithoutRows(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE e (id INT PRIMARY KEY, a INT)"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"SELECT id FROM e WHERE nope = 1",
		"SELECT COUNT(nope) FROM e",
		"SELECT id, nope + 1 FROM e",
		"SELECT TABLE_NAME, nope FROM information_schema.COLUMNS WHERE TABLE_NAME = 'zz'",
		"SELECT id FROM e WHERE a = 1 AND (nope IS NULL OR id > 0)",
	} {
		if got := rowsToStr(t, db, ctx, q); !strings.Contains(got, "Unknown column 'nope' in '") {
			t.Errorf("%s: %s, want an unknown column error", q, got)
		}
	}
	// Valid references, aliases and variables still run.
	for _, q := range []string{
		"SELECT id AS x, COUNT(a) FROM e WHERE a > 0 AND @v IS NULL GROUP BY id",
		"SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'zz'",
		"SELECT id FROM e WHERE EXISTS (SELECT 1 FROM e e2 WHERE e2.id = e.id)",
	} {
		if got := rowsToStr(t, db, ctx, q); strings.HasPrefix(got, "ERR") {
			t.Errorf("%s: %s", q, got)
		}
	}
}
