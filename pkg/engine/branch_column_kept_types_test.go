package engine

import (
	"context"
	"strings"
	"testing"
)

// IF/CASE/COALESCE/NULLIF over columns keep MySQL's types: integer
// branches the widest integer type, FLOAT a FLOAT (printed with six
// digits), JSON and YEAR theirs; NULLIF of a temporal column is a
// VARCHAR; GREATEST of JSON columns a string.
func TestBranchColumnKeptTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE bck (id INT PRIMARY KEY, e ENUM('a','bb'), i INT, t TINYINT, y YEAR, f FLOAT, j JSON, j2 JSON, dt DATE, dtm DATETIME(3))",
		"INSERT INTO bck VALUES (1, 'a', 1, 3, 2024, 1.1, '[1]', '{}', '2024-01-02', '2024-01-02 03:04:05.678')")
	rows, err := db.Query(ctx, "SELECT IF(id, i, t), IF(id, y, NULL), IF(id, f, NULL), IFNULL(j, j2), NULLIF(dt, 0), NULLIF(dtm, 0), NULLIF(e, 'x'), GREATEST(j, j) FROM bck")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	parts := rows.ColumnTypeHints()
	_ = rows.Close()
	for i, want := range []string{"INT", "YEAR", "FLOAT", "JSON", "VARCHAR(10)", "VARCHAR(23)", "VARCHAR(2)"} {
		if i >= len(parts) || parts[i] != want {
			t.Errorf("hint %d of %v, want %s", i, parts, want)
		}
	}
	if len(parts) == 8 && parts[7] == "JSON" {
		t.Errorf("GREATEST(j, j) is JSON, want a string: %v", parts)
	}
}

// ENUM and SET columns are no JSON documents (3146), though JSON_QUOTE,
// JSON_UNQUOTE and JSON_ARRAY take them as strings.
func TestEnumColumnJSONArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ejc (id INT PRIMARY KEY, e ENUM('a','bb'), st SET('x','y'), j JSON)",
		"INSERT INTO ejc VALUES (1, 'bb', 'x,y', '{\"a\": 1}')")
	for _, q := range []string{"SELECT JSON_TYPE(e) FROM ejc", "SELECT JSON_LENGTH(st) FROM ejc", "SELECT JSON_CONTAINS(j, e) FROM ejc"} {
		if err := queryErr(ctx, db, q); err == nil || !strings.Contains(err.Error(), "Invalid data type for JSON data") {
			t.Errorf("%s: %v, want 3146", q, err)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT JSON_QUOTE(e), JSON_UNQUOTE(e), JSON_ARRAY(e) FROM ejc"); got != `"bb",bb,["bb"]` {
		t.Errorf("quoting %s", got)
	}
}

// queryErr runs q and returns its error, from the query or its rows.
func queryErr(ctx context.Context, db *DB, q string) error {
	rows, err := db.Query(ctx, q)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

// IF/COALESCE/NULLIF of one string column type keep MySQL's CREATE TABLE
// ... AS SELECT types (a BLOB is no DOUBLE, a TEXT a LONGTEXT, a CHAR(n)
// a VARCHAR(n)), and IF(c, text, NULL) + 1 reads the text quietly, so the
// strict CREATE TABLE ... AS SELECT does not fail.
func TestBranchStringColumnCTASTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE bsc (id INT PRIMARY KEY, bl BLOB, tx TEXT, c CHAR(5), b VARBINARY(10))",
		"INSERT INTO bsc VALUES (1, 'blob', 'hello', 'ab', 'xy')",
		"CREATE TABLE bsc2 AS SELECT IF(id, bl, NULL) a, IF(id, tx, NULL) b2, IF(id, c, NULL) c2, IF(id, b, NULL) d, NULLIF(bl, 'x') m, IF(id, tx, NULL) + 1 g FROM bsc")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'bsc2' ORDER BY ORDINAL_POSITION")
	if want := "a,longblob b2,longtext c2,varchar(5) d,varbinary(10) m,longblob g,double"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
	if got := queryRowsText(t, db, ctx, "SELECT a, b2, c2, d, m, g FROM bsc2"); got != "blob,hello,ab,xy,blob,1" {
		t.Errorf("values %s", got)
	}
}

// String results over numbers count MySQL's lengths in CREATE TABLE ...
// AS SELECT: REPEAT(int_col, 2) is VARCHAR(22), IFNULL(char5, 0)
// VARCHAR(5), an integer literal its digits and sign (CONCAT(5) is
// VARCHAR(2), CONCAT(-5) too); IFNULL of TINYINTs stays TINYINT while
// COALESCE of them is INT.
func TestStringResultLengthsOverNumbers(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE srl (id INT PRIMARY KEY, i INT, c CHAR(5), dt DATE, b TINYINT)",
		"INSERT INTO srl VALUES (1, 7, 'ab', '2024-01-02', 3)",
		"CREATE TABLE srl2 AS SELECT REPEAT(i, 2) a, REPEAT(dt, 2) b2, IFNULL(c, 0) c2, IFNULL(c, 12345678) d, CONCAT(5) e, CONCAT(-5) f, CONCAT(-12.5) g, IFNULL(i, 0) h, IFNULL(b, b) k, COALESCE(b, b) l FROM srl")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'srl2' ORDER BY ORDINAL_POSITION")
	if want := "a,varchar(22) b2,varchar(20) c2,varchar(5) d,varchar(9) e,varchar(2) f,varchar(2) g,varchar(5) h,bigint k,tinyint l,int"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
}
