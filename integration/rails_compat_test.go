package integration

import "testing"

// Rails' MySQL adapter (ActiveRecord 7.2) names columns with strings
// (SELECT fk.referenced_table_name AS 'to_table' ... in its foreign-key
// introspection), which MySQL accepts and the parser rejected.
func TestStringColumnAliases(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE p (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_c FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE)")
	rows, err := db.Query(ctx, "SELECT 1 AS 'one', 2 AS \"two\", 3 'three', 'a' 'b'")
	if err != nil {
		t.Fatal(err)
	}
	if got := rows.Columns(); len(got) != 4 || got[0] != "one" || got[1] != "two" || got[2] != "three" {
		t.Errorf("columns %v", got)
	}
	rows.Close()
	q := "SELECT fk.referenced_table_name AS 'to_table', fk.column_name AS 'column', rc.delete_rule AS 'on_delete' " +
		"FROM information_schema.referential_constraints rc JOIN information_schema.key_column_usage fk " +
		"USING (constraint_schema, constraint_name) WHERE fk.referenced_column_name IS NOT NULL AND fk.table_name = 'c' AND rc.table_name = 'c'"
	if got := rowsToStr(t, db, ctx, q); got != "p|pid|CASCADE" {
		t.Errorf("%s = %q", q, got)
	}
}

// MySQL's hexadecimal and bit-value literals, x'0102ff' and b'0101', are
// strings of those bytes; MySQL Connector/J sends BLOB parameters of
// client-side prepared statements as x'...', which did not parse.
func TestHexAndBitStringLiterals(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE bl (id INT PRIMARY KEY, data BLOB)")
	mustExec(t, db, ctx, "INSERT INTO bl VALUES (1, x'0102ff00fe'), (2, X'4142'), (3, b'01000011')")
	if got := rowsToStr(t, db, ctx, "SELECT id, HEX(data), LENGTH(data) FROM bl ORDER BY id"); got != "1|0102FF00FE|5;2|4142|2;3|43|1" {
		t.Errorf("rows: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT x'4142' = 'AB', b'1'"); got != "true|\x01" && got != "1|\x01" {
		t.Errorf("literals: %q", got)
	}
}
