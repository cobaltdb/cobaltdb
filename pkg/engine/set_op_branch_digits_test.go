package engine

import "testing"

// An IF, CASE, IFNULL or COALESCE item of a set operation branch is
// written into a string column with the chosen argument's own digits
// (IFNULL(d, 0) is '0' or '-3.50'), as MySQL's val_str reads it; in
// other columns its values are numbers of the item's DECIMAL type, so
// -3.50 and -3.5 are one row of a UNION. The answers are MySQL 8.4's
// (numeric columns are sent with the column's scale by the protocol).
func TestSetOpBranchFunctionDigits(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sbd (id INT PRIMARY KEY, d DECIMAL(6,2), f DOUBLE, dt DATE)",
		"INSERT INTO sbd VALUES (1, -3.5, -1e3, '2024-01-02'), (2, NULL, 2.5, NULL), (3, 1.25, NULL, '1999-12-31')")
	for q, want := range map[string]string{
		"SELECT IFNULL(d, 0) AS c FROM sbd UNION ALL SELECT 'x'":                          "-3.50 0 1.25 x",
		"SELECT COALESCE(d, 1.5) AS c FROM sbd UNION ALL SELECT dt FROM sbd WHERE id = 1": "-3.50 1.5 1.25 2024-01-02",
		"SELECT * FROM (SELECT IFNULL(d, 0) AS c FROM sbd UNION ALL SELECT 'x') w":        "-3.50 0 1.25 x",
		"SELECT IF(id > 0, d, 0) AS c FROM sbd UNION SELECT -3.5":                         "-3.5 <nil> 1.25",
		"SELECT * FROM (SELECT IF(id > 0, d, 0) AS c FROM sbd UNION SELECT -3.5) w":       "-3.5 <nil> 1.25",
		"SELECT IF(id > 0, d, 0) AS c FROM sbd UNION SELECT f FROM sbd":                   "-3.5 <nil> 1.25 -1000 2.5",
		"SELECT IFNULL(d, 0) AS c FROM sbd UNION SELECT 0":                                "-3.5 0 1.25",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	// The item's type is a DECIMAL of its widest branch, so the UNION
	// column is one (MySQL: -3.500, 1.250).
	rows, err := db.Query(ctx, "SELECT IF(id > 0, d, 0) AS c FROM sbd UNION SELECT CAST(-3.5 AS DECIMAL(5,3))")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if hints := rows.ColumnTypeHints(); len(hints) != 1 || hints[0] != "DECIMAL(7,3)" {
		t.Errorf("column type %v, want DECIMAL(7,3)", hints)
	}
}

// A derived set operation column takes a later branch's DECIMAL type
// when its first branch is NULL, and the wider of two DECIMALs; MIN/MAX
// of a date column make a whole-tree string column, whose numbers keep
// their own branch's digits. The answers are MySQL 8.4's.
func TestSetOpDecimalAndAggregateDateColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sbd (id INT PRIMARY KEY, d DECIMAL(6,2), u INT UNSIGNED, dt DATE)",
		"INSERT INTO sbd VALUES (1, -3.5, 5, '2024-01-02'), (2, NULL, 0, NULL), (3, 1.25, NULL, '1999-12-31')")
	for q, want := range map[string]string{
		"SELECT * FROM (SELECT NULL AS c FROM sbd UNION ALL SELECT d FROM sbd UNION ALL SELECT 'x') w":               "<nil> <nil> <nil> -3.50 <nil> 1.25 x",
		"SELECT u AS c FROM sbd UNION SELECT d FROM sbd UNION SELECT MAX(dt) FROM sbd GROUP BY id":                   "5 0 <nil> -3.50 1.25 2024-01-02 1999-12-31",
		"SELECT * FROM (SELECT u AS c FROM sbd UNION SELECT d FROM sbd UNION SELECT MAX(dt) FROM sbd GROUP BY id) w": "5 0 <nil> -3.50 1.25 2024-01-02 1999-12-31",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT * FROM (SELECT NULL AS c FROM sbd UNION SELECT d FROM sbd) w":              "DECIMAL(6,2)", // <nil> -3.50 1.25
		"SELECT * FROM (SELECT d AS c FROM sbd UNION SELECT CAST(-3.5 AS DECIMAL(5,3))) w": "DECIMAL(7,3)", // -3.500 <nil> 1.250
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if hints := rows.ColumnTypeHints(); len(hints) != 1 || hints[0] != want {
			t.Errorf("%s: column type %v, want %s", q, hints, want)
		}
		rows.Close()
	}
}
