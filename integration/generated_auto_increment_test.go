package integration

import (
	"context"
	"testing"
)

// TestGeneratedColumnRefusesAutoIncrement pins MySQL 8.4's 3109: a
// generated column may not read an AUTO_INCREMENT column, whose value is
// not known when the row is computed (CREATE TABLE, ADD COLUMN, and a
// MODIFY making a column it reads AUTO_INCREMENT). It was accepted.
func TestGeneratedColumnRefusesAutoIncrement(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g4 (id INT AUTO_INCREMENT PRIMARY KEY, k INT)")
	mustExec(t, db, ctx, "CREATE TABLE g5 (id INT PRIMARY KEY, k INT, g INT AS (k + 1))")
	const want = "Generated column 'g' cannot refer to auto-increment column."
	for _, q := range []string{
		"CREATE TABLE g3 (id INT AUTO_INCREMENT PRIMARY KEY, k INT, g VARCHAR(30) AS (CONCAT(k, '-', id)) STORED)",
		"ALTER TABLE g4 ADD COLUMN g INT AS (id + 1)",
		"ALTER TABLE g5 MODIFY k INT AUTO_INCREMENT UNIQUE",
	} {
		if _, err := db.Exec(ctx, q); err == nil || err.Error() != want {
			t.Errorf("%s: got %v, want %s", q, err, want)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE g5 MODIFY g INT AS (id * 2)")
}
