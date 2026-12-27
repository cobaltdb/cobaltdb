package engine

import "testing"

// TestShowExtended: SHOW EXTENDED COLUMNS and INDEX list InnoDB's hidden
// columns and the key parts it appends, as MySQL 8.4 does.
func TestShowExtended(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sx (id INT PRIMARY KEY, a VARCHAR(5), KEY ka (a))",
		"CREATE TABLE sx2 (a INT, b TEXT, c INT AS (a+1) VIRTUAL, KEY kb (b(4)), UNIQUE KEY ua (a))")
	for _, c := range []struct{ q, want string }{
		{"SHOW EXTENDED COLUMNS FROM sx LIKE 'DB%'", "DB_TRX_ID,,NO,,<nil>, DB_ROLL_PTR,,NO,,<nil>,"},
		{"SHOW EXTENDED COLUMNS FROM sx2 WHERE Field LIKE 'DB_RO%'", "DB_ROW_ID,,NO,,<nil>, DB_ROLL_PTR,,NO,,<nil>,"},
		{"SHOW EXTENDED INDEX FROM sx WHERE Key_name = 'ka'",
			"sx,1,ka,1,a,A,0,<nil>,<nil>,YES,BTREE,,,YES,<nil> sx,1,ka,2,id,A,<nil>,<nil>,<nil>,,BTREE,,,YES,<nil>"},
		{"SHOW EXTENDED INDEX FROM sx2 WHERE Key_name = 'PRIMARY'",
			"sx2,0,PRIMARY,1,DB_ROW_ID,A,<nil>,<nil>,<nil>,,BTREE,,,YES,<nil> sx2,0,PRIMARY,2,DB_TRX_ID,A,<nil>,<nil>,<nil>,,BTREE,,,YES,<nil> " +
				"sx2,0,PRIMARY,3,DB_ROLL_PTR,A,<nil>,<nil>,<nil>,,BTREE,,,YES,<nil> sx2,0,PRIMARY,4,a,A,<nil>,<nil>,<nil>,YES,BTREE,,,YES,<nil> " +
				"sx2,0,PRIMARY,5,b,A,<nil>,<nil>,<nil>,YES,BTREE,,,YES,<nil>"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
