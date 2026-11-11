package integration

import (
	"testing"
)

// TestIgnoreSkipsCheckAndForeignKeyRows pins MySQL's IGNORE for CHECK
// constraints and foreign keys: UPDATE IGNORE leaves a row whose new
// values fail a CHECK or have no parent and changes the others, and
// INSERT IGNORE ... ON DUPLICATE KEY UPDATE skips a row (inserted or
// updated) whose foreign key fails. A CHECK failure failed the whole
// UPDATE IGNORE.
func TestIgnoreSkipsCheckAndForeignKeyRows(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE p1 (id INT PRIMARY KEY)",
		"INSERT INTO p1 VALUES (1), (2)",
		"CREATE TABLE c1 (id INT PRIMARY KEY, pid INT, v INT CHECK (v < 400), FOREIGN KEY (pid) REFERENCES p1 (id))",
		"INSERT INTO c1 VALUES (1, 1, 10), (2, 2, 300), (3, 1, 20)",
		"UPDATE IGNORE c1 SET v = v + 150",
		"UPDATE IGNORE c1 SET pid = id",
		"INSERT IGNORE INTO c1 VALUES (4, 9, 1) ON DUPLICATE KEY UPDATE v = 1",
		"INSERT IGNORE INTO c1 VALUES (1, 1, 1) ON DUPLICATE KEY UPDATE pid = 9",
	} {
		mustExec(t, db, ctx, s)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, pid, v FROM c1 ORDER BY id"), "1|1|160;2|2|300;3|1|170"; got != want {
		t.Fatalf("c1 = %s, want %s", got, want)
	}
}
