package integration

import (
	"context"
	"testing"
)

// TestForeignKeyActionOnStoredGeneratedBase pins MySQL 8.4's 1215: a
// foreign key whose ON DELETE/UPDATE action changes its columns (CASCADE,
// SET NULL) is refused when a STORED generated column reads one of them,
// in CREATE TABLE, ADD FOREIGN KEY and ADD COLUMN; RESTRICT/NO ACTION and
// VIRTUAL columns are fine. Such keys were accepted.
func TestForeignKeyActionOnStoredGeneratedBase(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE gp (id INT PRIMARY KEY)",
		"CREATE TABLE gc3 (id INT PRIMARY KEY, pid INT, g INT AS (pid + 1) STORED, FOREIGN KEY (pid) REFERENCES gp (id) ON DELETE RESTRICT ON UPDATE NO ACTION)",
		"CREATE TABLE gc4 (id INT PRIMARY KEY, pid INT, g INT AS (pid + 1) VIRTUAL, FOREIGN KEY (pid) REFERENCES gp (id) ON DELETE CASCADE)",
		"CREATE TABLE gc5 (id INT PRIMARY KEY, pid INT, g INT AS (pid + 1) STORED)",
		"CREATE TABLE gc6 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES gp (id) ON DELETE CASCADE)",
		"ALTER TABLE gc6 ADD COLUMN h INT AS (pid * 2) VIRTUAL",
	} {
		mustExec(t, db, ctx, q)
	}
	for _, q := range []string{
		"CREATE TABLE gc1 (id INT PRIMARY KEY, pid INT, g INT AS (pid + 1) STORED, FOREIGN KEY (pid) REFERENCES gp (id) ON DELETE CASCADE)",
		"CREATE TABLE gc2 (id INT PRIMARY KEY, pid INT, g INT AS (pid + 1) STORED, FOREIGN KEY (pid) REFERENCES gp (id) ON UPDATE SET NULL)",
		"ALTER TABLE gc5 ADD CONSTRAINT f5 FOREIGN KEY (pid) REFERENCES gp (id) ON DELETE SET NULL",
		"ALTER TABLE gc6 ADD COLUMN g INT AS (pid * 2) STORED",
	} {
		if _, err := db.Exec(ctx, q); err == nil || err.Error() != "Cannot add foreign key constraint" {
			t.Errorf("%s: got %v, want Cannot add foreign key constraint", q, err)
		}
	}
}
