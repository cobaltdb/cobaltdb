package integration

import (
	"strings"
	"testing"
)

// DROP COLUMN of a column in a multi-column index keeps the index over
// the other columns, as MySQL 8.4 does; a UNIQUE one whose rest repeats
// fails the statement (1062) and leaves the column. The last column
// cannot be dropped (1090), and a referenced primary key column names
// the foreign key (1829) before the primary key.
func TestDropColumnNarrowsIndexes(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE ix (id INT PRIMARY KEY, a INT, b INT, c INT, KEY k (a, b DESC), KEY solo (a), UNIQUE KEY u (b, c))")
	mustExec(t, db, ctx, "INSERT INTO ix VALUES (1, 1, 1, 1), (2, 2, 1, 2), (3, 3, 2, 2)")
	mustExec(t, db, ctx, "ALTER TABLE ix DROP COLUMN a")
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE ix")
	if !strings.Contains(show, "UNIQUE KEY `u` (`b`,`c`),\n  KEY `k` (`b` DESC)\n") || strings.Contains(show, "solo") {
		t.Fatalf("after DROP COLUMN a:\n%s", show)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM ix WHERE b = 1 ORDER BY id"); got != "1;2" {
		t.Fatalf("narrowed index lookup: %q", got)
	}
	_, err := db.Exec(ctx, "ALTER TABLE ix DROP COLUMN c")
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
		t.Fatalf("DROP COLUMN c over a repeating UNIQUE rest: %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, b, c FROM ix ORDER BY id"); got != "1|1|1;2|1|2;3|2|2" {
		t.Fatalf("after the refused DROP: %q", got)
	}
	show = rowsToStr(t, db, ctx, "SHOW CREATE TABLE ix")
	if !strings.Contains(show, "UNIQUE KEY `u` (`b`,`c`)") || !strings.Contains(show, "`c` int") {
		t.Fatalf("refused DROP changed the table:\n%s", show)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ix VALUES (4, 1, 1)"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
		t.Fatalf("UNIQUE (b, c) after the refused DROP: %v", err)
	}

	mustExec(t, db, ctx, "CREATE TABLE one (a INT)")
	if _, err := db.Exec(ctx, "ALTER TABLE one DROP COLUMN a"); err == nil || !strings.Contains(err.Error(), "You can't delete all columns with ALTER TABLE") {
		t.Fatalf("drop of the last column: %v", err)
	}

	mustExec(t, db, ctx, "CREATE TABLE par (pk INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "CREATE TABLE kid (id INT PRIMARY KEY, p INT, CONSTRAINT fk1 FOREIGN KEY (p) REFERENCES par(pk))")
	if _, err := db.Exec(ctx, "ALTER TABLE par DROP COLUMN pk"); err == nil || !strings.Contains(err.Error(), "Cannot drop column 'pk': needed in a foreign key constraint 'fk1' of table 'kid'") {
		t.Fatalf("drop of a referenced primary key column: %v", err)
	}
}
