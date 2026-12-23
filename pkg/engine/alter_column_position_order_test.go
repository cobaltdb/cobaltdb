package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL places the FIRST / AFTER moves of an ALTER TABLE's MODIFY and
// CHANGE actions together with its added columns, in statement order,
// after every in-place change (mysql_prepare_alter_table): `ADD COLUMN e
// INT FIRST, MODIFY d INT FIRST` leaves d before e. MySQL 8.4's results.
func TestAlterColumnPositionsInStatementOrder(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE m1 (id INT PRIMARY KEY, a INT, b INT, c INT, d INT)",
		"CREATE TABLE m2 (id INT PRIMARY KEY, a INT, b INT, c INT, d INT)",
		"INSERT INTO m1 VALUES (1, 10, 20, 30, 40)",
		"ALTER TABLE m1 ADD COLUMN e INT FIRST, MODIFY d SMALLINT DEFAULT 2 FIRST",
		"ALTER TABLE m1 MODIFY a INT AFTER c, ADD COLUMN f INT AFTER a",
		"ALTER TABLE m1 CHANGE b x INT FIRST, MODIFY c INT AFTER x, ADD COLUMN g INT FIRST",
		"ALTER TABLE m2 MODIFY a INT AFTER d, MODIFY d INT FIRST, ADD COLUMN h INT AFTER d",
		"ALTER TABLE m2 RENAME COLUMN b TO y, ADD COLUMN f VARCHAR(5) NOT NULL FIRST, MODIFY c INT FIRST",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for table, want := range map[string]string{
		"m1": "g,x,c,d,e,id,a,f",
		"m2": "c,f,d,h,id,y,a",
	} {
		def, err := db.catalog.GetTable(table)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, col := range def.Columns {
			names = append(names, col.Name)
		}
		if got := strings.Join(names, ","); got != want {
			t.Errorf("%s columns: %s, want %s", table, got, want)
		}
	}
	rows, err := db.Query(ctx, "SELECT g, x, c, d, e, id, a, f FROM m1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no row")
	}
	vals := make([]interface{}, 8)
	ptrs := make([]interface{}, 8)
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		t.Fatal(err)
	}
	got := strings.ReplaceAll(strings.Join(strings.Fields(strings.Trim(fmt.Sprint(vals), "[]")), ","), "<nil>", "NULL")
	if got != "NULL,20,30,40,NULL,1,10,NULL" {
		t.Errorf("row: %s", got)
	}
}
