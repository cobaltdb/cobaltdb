package engine

import (
	"context"
	"strings"
	"testing"
)

// An ALTER TABLE's ADD CHECK naming a column the statement drops or
// renames is MySQL's 1054 when the statement is prepared: before a MODIFY
// converting rows fails, and after the other name checks (1091, 1054 of a
// column action, 3821, 1060, 1072). Unnamed checks are named past the
// highest <t>_chk_N the statement keeps, in statement order. Results are
// MySQL 8.4's.
func TestAlterAddCheckUnknownColumnFirst(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE ck (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5), CHECK (a > -100))",
		"INSERT INTO ck VALUES (1, 1, 1, 'v')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"ALTER TABLE ck DROP COLUMN zz, ADD CHECK (q > 1)", "Can't DROP 'zz'; check that column/key exists"},
		{"ALTER TABLE ck MODIFY zz INT, ADD CHECK (q > 1)", "Unknown column 'zz' in 'ck'"},
		{"ALTER TABLE ck DROP CHECK nope, ADD CHECK (q > 1)", "Check constraint 'nope' is not found in the table."},
		{"ALTER TABLE ck ADD CHECK (a > 1), ADD CHECK (q > 1)", "Unknown column 'q' in 'check constraint ck_chk_3 expression'"},
		{"ALTER TABLE ck RENAME COLUMN b TO b2, ADD CHECK (b > 1)", "Unknown column 'b' in 'check constraint ck_chk_2 expression'"},
		{"ALTER TABLE ck DROP CHECK ck_chk_1, ADD CHECK (q > 1)", "Unknown column 'q' in 'check constraint ck_chk_1 expression'"},
		{"ALTER TABLE ck ADD CONSTRAINT ck_chk_5 CHECK (a > 0), ADD CHECK (q > 1)", "Unknown column 'q' in 'check constraint ck_chk_2 expression'"},
		{"ALTER TABLE ck ADD CONSTRAINT nm CHECK (a > 0), ADD CONSTRAINT n2 CHECK (q > 1)", "Unknown column 'q' in 'check constraint n2 expression'"},
		{"ALTER TABLE ck MODIFY c INT NOT NULL, DROP COLUMN b, ADD CHECK (b <> 7)", "Unknown column 'b' in 'check constraint ck_chk_2 expression'"},
		{"ALTER TABLE ck ADD COLUMN n INT, ADD CHECK (n > 1)", ""},
	} {
		_, err := db.Exec(ctx, c.sql)
		got := ""
		if err != nil {
			got = err.Error()
		}
		if c.want == "" && err != nil || c.want != "" && !strings.Contains(got, c.want) {
			t.Errorf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
