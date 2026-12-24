package engine

import (
	"strings"
	"testing"
)

// Foreign keys over the same columns get one generated index, named after
// the last of them and placed there; a foreign key whose columns start
// another's gets none, as MySQL 8.4 prepares the generated keys.
func TestForeignKeyGeneratedIndexIsTheLast(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	keys := func(table string) string {
		t.Helper()
		got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE "+table)
		var out []string
		for _, line := range strings.Split(got, "\n") {
			if f := strings.Fields(line); len(f) > 2 && f[0] == "KEY" {
				out = append(out, f[1]+f[2])
			}
		}
		return strings.Join(out, " ")
	}
	exec("CREATE TABLE cp (id INT PRIMARY KEY, u INT, UNIQUE KEY (u), UNIQUE KEY (id, u))")
	for _, c := range []struct{ create, want string }{
		{"CREATE TABLE c1 (id INT PRIMARY KEY, a INT, b INT, CONSTRAINT x2 FOREIGN KEY (a) REFERENCES cp (id), KEY k (b), CONSTRAINT x1 FOREIGN KEY (a) REFERENCES cp (u))",
			"`k`(`b`), `x1`(`a`),"},
		{"CREATE TABLE c2 (id INT PRIMARY KEY, a INT, b INT, CONSTRAINT x2 FOREIGN KEY (a) REFERENCES cp (id), KEY k (b), CONSTRAINT x1 FOREIGN KEY (a, b) REFERENCES cp (id, u))",
			"`k`(`b`), `x1`(`a`,`b`),"},
		{"CREATE TABLE c3 (id INT PRIMARY KEY, a INT, CONSTRAINT x1 FOREIGN KEY (a) REFERENCES cp (id), FOREIGN KEY (a) REFERENCES cp (u))",
			"`a`(`a`),"},
	} {
		exec(c.create)
		table := strings.Fields(c.create)[2]
		if got := keys(table); got != c.want {
			t.Errorf("%s: got %s, want %s", table, got, c.want)
		}
	}
}
