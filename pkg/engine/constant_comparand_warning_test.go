package engine

import "testing"

// A string literal or parameter compared with a number warns once per
// statement, as MySQL converts the constant before reading rows (it
// warned once per row), and the warning says DECIMAL next to a
// DECIMAL-typed column expression.
func TestConstantComparandWarnsOnce(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE cw (id INT PRIMARY KEY, i INT, d DECIMAL(6,2))",
		"INSERT INTO cw VALUES (1, 1, 1.50), (2, 2, 2.00), (3, -1, -1.25), (4, NULL, NULL), (5, 10, 10.00)")
	for _, c := range []struct {
		q    string
		args []interface{}
		want string
	}{
		{"SELECT id FROM cw WHERE i < 'b'", nil, "Warning,0,Truncated incorrect DOUBLE value: 'b'"},
		{"SELECT id FROM cw WHERE i < ?", []interface{}{"b"}, "Warning,0,Truncated incorrect DOUBLE value: 'b'"},
		{"SELECT id FROM cw WHERE 'b' > d + 0", nil, "Warning,0,Truncated incorrect DECIMAL value: 'b'"},
		{"SELECT id FROM cw WHERE i < 'b' AND 'c' < d", nil, "Warning,0,Truncated incorrect DOUBLE value: 'b' Warning,0,Truncated incorrect DECIMAL value: 'c'"},
	} {
		rows, err := db.Query(ctx, c.q, c.args...)
		if err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		for rows.Next() {
		}
		rows.Close()
		if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != c.want {
			t.Errorf("%s: warnings %s", c.q, got)
		}
	}
}
