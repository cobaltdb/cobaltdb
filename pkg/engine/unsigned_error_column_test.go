package engine

import (
	"strings"
	"testing"
)

// A derived table or CTE reading an UNSIGNED column keeps it unsigned
// (u - 1 of 0 is 1690, it was -1), and 1690 names a single-table
// statement's column by its table, `db`.`t`.`c`, as MySQL does.
func TestUnsignedThroughDerivedAndErrorColumnNames(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE ws (id INT PRIMARY KEY, u BIGINT UNSIGNED, i BIGINT)",
		"INSERT INTO ws VALUES (1, 0, 9223372036854775807)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT u - 1 FROM (SELECT u FROM ws) d", "BIGINT UNSIGNED value is out of range"},
		{"WITH c AS (SELECT u FROM ws LIMIT 3) SELECT u - 1 FROM c", "BIGINT UNSIGNED value is out of range"},
		{"SELECT u - 1 FROM (SELECT u FROM ws UNION ALL SELECT u FROM ws) d", "BIGINT UNSIGNED value is out of range"},
		{"SELECT u - 1 FROM ws", "'(`cobaltdb`.`ws`.`u` - 1)'"},
		{"SELECT x.u - 1 FROM ws x", "'(`cobaltdb`.`x`.`u` - 1)'"},
		{"UPDATE ws SET u = u - 1", "'(`cobaltdb`.`ws`.`u` - 1)'"},
		{"UPDATE ws SET i = i + 1", "'(`cobaltdb`.`ws`.`i` + 1)'"},
		{"DELETE FROM ws WHERE u - 1 > 0", "'(`cobaltdb`.`ws`.`u` - 1)'"},
		{"INSERT INTO ws SELECT 2, u - 1, 0 FROM ws", "'(`cobaltdb`.`ws`.`u` - 1)'"},
	} {
		var err error
		if strings.HasPrefix(c.q, "SELECT") || strings.HasPrefix(c.q, "WITH") {
			rows, qerr := db.Query(ctx, c.q)
			if err = qerr; err == nil {
				for rows.Next() {
				}
				err = rows.Err()
				rows.Close()
			}
		} else {
			_, err = db.Exec(ctx, c.q)
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %s", c.q, err, c.want)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT d.u + 1, d.u FROM (SELECT u FROM ws) d"); got != "1,0" {
		t.Errorf("got %q", got)
	}
}
