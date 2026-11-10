package integration

import (
	"strings"
	"testing"
)

// Kanboard's migrations (found installing it): MODIFY ... UNIQUE adds a
// second unique key (name_2) that a later migration drops by name, CONVERT
// TO CHARACTER SET changes the table and its text columns, and a foreign
// key the statement names *_ibfk_N gets an index of that name.
func TestKanboardMigrationDDL(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE projects (id INT NOT NULL AUTO_INCREMENT, name VARCHAR(50) UNIQUE, PRIMARY KEY (id))")
	mustExec(t, db, ctx, "ALTER TABLE projects MODIFY name VARCHAR(255) NOT NULL UNIQUE")
	mustExec(t, db, ctx, "ALTER TABLE `projects` DROP INDEX `name`")
	mustExec(t, db, ctx, "ALTER TABLE `projects` DROP INDEX `name_2`")
	mustExec(t, db, ctx, "CREATE TABLE u2 (a INT UNIQUE KEY)")

	mustExec(t, db, ctx, "CREATE TABLE c1 (id INT PRIMARY KEY, a TEXT NOT NULL, b VARCHAR(20) COLLATE utf8mb3_bin, c TINYTEXT, g BLOB, UNIQUE KEY ub (b)) CHARSET=utf8")
	mustExec(t, db, ctx, "INSERT INTO c1 VALUES (1, 'x', 'Abc', 't', 'g')")
	mustExec(t, db, ctx, "ALTER TABLE c1 CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE c1")
	for _, want := range []string{
		"`a` mediumtext COLLATE utf8mb4_unicode_ci NOT NULL",
		"`b` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL",
		"`c` text COLLATE utf8mb4_unicode_ci",
		"`g` blob",
		"DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE c1 lacks %q:\n%s", want, got)
		}
	}
	// The unique index compares under the new collation.
	if _, err := db.Exec(ctx, "INSERT INTO c1 VALUES (2, 'x', 'ABC', 't', 'g')"); err == nil {
		t.Errorf("duplicate 'ABC' under utf8mb4_unicode_ci was accepted")
	}

	mustExec(t, db, ctx, "CREATE TABLE sw (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE tk (id INT PRIMARY KEY, swimlane_id INT, b INT, d INT)")
	mustExec(t, db, ctx, "ALTER TABLE tk ADD CONSTRAINT tk_swimlane_ibfk_1 FOREIGN KEY (swimlane_id) REFERENCES sw(id) ON DELETE CASCADE")
	mustExec(t, db, ctx, "ALTER TABLE tk ADD FOREIGN KEY (b) REFERENCES sw(id)")
	mustExec(t, db, ctx, "ALTER TABLE tk ADD CONSTRAINT a_fk FOREIGN KEY idx_d (d) REFERENCES sw(id)")
	got = rowsToStr(t, db, ctx, "SHOW CREATE TABLE tk")
	for _, want := range []string{
		"KEY `tk_swimlane_ibfk_1` (`swimlane_id`)",
		"KEY `b` (`b`)",
		"KEY `a_fk` (`d`)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE tk lacks %q:\n%s", want, got)
		}
	}
	// Foreign keys are listed by name, as MySQL does.
	a, b, c := strings.Index(got, "CONSTRAINT `a_fk`"), strings.Index(got, "CONSTRAINT `tk_ibfk_1`"), strings.Index(got, "CONSTRAINT `tk_swimlane_ibfk_1`")
	if a < 0 || b < 0 || c < 0 || !(a < b && b < c) {
		t.Errorf("foreign keys not in name order:\n%s", got)
	}
}
