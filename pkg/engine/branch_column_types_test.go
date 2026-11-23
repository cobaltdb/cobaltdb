package engine

import (
	"context"
	"strings"
	"testing"
)

// IF/NULLIF/CASE/COALESCE over columns of one temporal, ENUM or SET type
// keep a type when every value is NULL, MEDIUMINT columns are MEDIUMINT,
// and CREATE TABLE ... AS SELECT gives MySQL 8.4's column types.
func TestBranchColumnTypesAndMediumint(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE q (id INT PRIMARY KEY, e ENUM('a','bb'), s SET('x','y'), d DATE, tm TIME(2), m MEDIUMINT)",
		"INSERT INTO q VALUES (1, 'bb', NULL, NULL, NULL, -8000000)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT NULLIF(e, 'bb'), IF(id > 1, e, NULL), CASE WHEN id THEN s END, IF(id > 1, d, NULL), COALESCE(tm, tm), m FROM q")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows.ColumnTypeHints(), "|")
	rows.Close()
	if want := "VARCHAR(2)|VARCHAR(2)|VARCHAR(3)|DATE|TIME(2)|MEDIUMINT"; got != want {
		t.Errorf("hints = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE c AS SELECT NULLIF(e, 'bb') a, IF(id > 1, e, NULL) b, CASE WHEN id THEN s END c, IF(id > 1, d, NULL) d2, COALESCE(tm, tm) t2 FROM q"); err != nil {
		t.Fatal(err)
	}
	r2, err := db.Query(ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'c' ORDER BY ORDINAL_POSITION")
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	var parts []string
	for r2.Next() {
		var n, ty string
		if err := r2.Scan(&n, &ty); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, n+" "+ty)
	}
	if got, want := strings.Join(parts, ","), "a varchar(2),b varchar(2),c varchar(3),d2 date,t2 time(2)"; got != want {
		t.Errorf("CTAS columns = %q, want %q", got, want)
	}
}

// A hex or bit literal is a binary string, VARBINARY in metadata and CTAS.
func TestHexLiteralIsVarbinary(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	rows, err := db.Query(ctx, "SELECT X'41', b'101', x'4a4b'")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows.ColumnTypeHints(), "|")
	rows.Close()
	if want := "VARBINARY(1)|VARBINARY(1)|VARBINARY(2)"; got != want {
		t.Errorf("hints = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE h AS SELECT X'4142' AS a"); err != nil {
		t.Fatal(err)
	}
	r2, err := db.Query(ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'h'")
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	var ty string
	for r2.Next() {
		if err := r2.Scan(&ty); err != nil {
			t.Fatal(err)
		}
	}
	if ty != "varbinary(2)" {
		t.Errorf("CTAS column type = %q, want varbinary(2)", ty)
	}
}
