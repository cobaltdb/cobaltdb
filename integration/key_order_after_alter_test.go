package integration

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL sorts a table's keys again at every ALTER TABLE from the order it
// stored, ties kept in that order, so a UNIQUE key whose column became NOT
// NULL (moving ahead of the nullable UNIQUE keys) stays there when the
// column is nullable again. CobaltDB sorted by creation each time, so
// after Huginn's migrations SHOW CREATE TABLE listed
// index_users_on_username after keys MySQL lists it before. Expected
// orders are MySQL 8.4's. MySQL also drops the primary key before it adds
// one, whichever comes first in the ALTER (CobaltDB failed with 1068).
func TestKeyOrderAfterAlter(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	keyRe := regexp.MustCompile("(PRIMARY KEY|UNIQUE KEY `\\w+`) \\(`(\\w+)`\\)")
	keys := func() string {
		t.Helper()
		var out []string
		for _, m := range keyRe.FindAllStringSubmatch(rowsToStr(t, db, ctx, "SHOW CREATE TABLE uy"), -1) {
			out = append(out, strings.TrimPrefix(m[1], "UNIQUE KEY ")+"("+m[2]+")")
		}
		return strings.Join(out, " ")
	}
	mustExec(t, db, ctx, "CREATE TABLE uy (id INT PRIMARY KEY, a INT, b INT, c INT, UNIQUE KEY ka (a), UNIQUE KEY kb (b), UNIQUE KEY kc (c))")
	mustExec(t, db, ctx, "ALTER TABLE uy MODIFY c INT NOT NULL")
	if got, want := keys(), "PRIMARY KEY(id) `kc`(c) `ka`(a) `kb`(b)"; got != want {
		t.Errorf("after MODIFY c NOT NULL: %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "ALTER TABLE uy MODIFY c INT NULL")
	if got, want := keys(), "PRIMARY KEY(id) `kc`(c) `ka`(a) `kb`(b)"; got != want {
		t.Errorf("after MODIFY c NULL: %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "ALTER TABLE uy MODIFY b INT NOT NULL")
	mustExec(t, db, ctx, "ALTER TABLE uy ADD PRIMARY KEY (b), DROP PRIMARY KEY")
	if got, want := keys(), "PRIMARY KEY(b) `kb`(b) `kc`(c) `ka`(a)"; got != want {
		t.Errorf("after the primary key change: %s, want %s", got, want)
	}
}
