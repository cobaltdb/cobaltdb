package integration

import (
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A duplicate-key error writes a DECIMAL value at its column's scale, as
// MySQL 8.4 does ("Duplicate entry '0.0'" for DECIMAL(4,1)); it wrote the
// index key's number ('0').
func TestDuplicateEntryDecimalScale(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE y3 (id INT PRIMARY KEY, c2 DECIMAL(4,1), d DECIMAL(10,3), e DECIMAL(5,0))")
	mustExec(t, db, ctx, "INSERT INTO y3 VALUES (1, 0, 1.5, 7), (2, 0.04, 1.5004, 7)")
	mustExec(t, db, ctx, "CREATE TABLE y11 (a DECIMAL(6,2) UNIQUE)")
	for _, c := range []struct{ sql, want string }{
		{"ALTER TABLE y3 ADD UNIQUE KEY u (c2)", "Duplicate entry '0.0' for key 'y3.u'"},
		{"ALTER TABLE y3 ADD UNIQUE KEY u2 (d, c2)", "Duplicate entry '1.500-0.0' for key 'y3.u2'"},
		{"ALTER TABLE y3 ADD UNIQUE KEY u3 (e)", "Duplicate entry '7' for key 'y3.u3'"},
		{"INSERT INTO y11 VALUES (3), (3.001)", "Duplicate entry '3.00' for key 'y11.a'"},
		{"INSERT INTO y11 VALUES (-1.5), (-1.5)", "Duplicate entry '-1.50' for key 'y11.a'"},
	} {
		_, err := db.Exec(ctx, c.sql)
		var dup *catalog.DuplicateKeyError
		if !errors.As(err, &dup) || dup.MySQLMessage() != c.want {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
}

// ADD PRIMARY KEY over a column holding NULL is MySQL's 1138 with its
// message alone ("Invalid use of NULL value").
func TestAddPrimaryKeyNullMessage(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE p1 (a INT, b INT)")
	mustExec(t, db, ctx, "INSERT INTO p1 VALUES (1, NULL)")
	if _, err := db.Exec(ctx, "ALTER TABLE p1 ADD PRIMARY KEY (a, b)"); err == nil || err.Error() != "Invalid use of NULL value" {
		t.Fatalf("err = %v", err)
	}
}
