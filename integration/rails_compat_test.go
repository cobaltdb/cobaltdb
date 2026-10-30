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
