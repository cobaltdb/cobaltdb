package engine

import (
	"strings"
	"testing"
)

// A parameter bound as a number or boolean written to a JSON column over
// the MySQL protocol is refused like a number literal (3140), as MySQL
// types it by its binary protocol type; a string parameter is JSON text.
func TestJSONColumnRefusesNumericParameters(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE jp (id INT PRIMARY KEY, c JSON)")
	for i, v := range []interface{}{int64(1), float64(1.5), uint64(7), true} {
		if _, err := db.Exec(ctx, "INSERT INTO jp VALUES (?, ?)", i+10, v); err == nil || !strings.Contains(err.Error(), "CAST") {
			t.Errorf("INSERT %T: err = %v", v, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO jp VALUES (?, ?)", 1, "12"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE jp SET c = ? WHERE id = 1", int64(5)); err == nil || !strings.Contains(err.Error(), "CAST") {
		t.Errorf("UPDATE: err = %v", err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT id, c FROM jp ORDER BY id"); got != "1,12" {
		t.Errorf("rows = %s", got)
	}
}
