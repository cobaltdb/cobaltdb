package integration

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterPrimaryKeyKeepsKeyPartOptions pins MySQL 8.4: ALTER TABLE ADD
// PRIMARY KEY keeps its key parts' prefixes and DESC, as CREATE TABLE does,
// and checks them (1089 for a prefix past the column, 1170 for a whole TEXT
// column in a MySQL session); DROP COLUMN of a key column keeps the rest's
// options, and an ALTER that fails restores them. They were dropped.
func TestAlterPrimaryKeyKeepsKeyPartOptions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	sess.SetSequentialUpdateSet(true) // as the MySQL protocol's sessions
	ctx := engine.WithSession(context.Background(), sess)
	keyOf := func(table string) string {
		t.Helper()
		got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table)
		return primaryKeyClause.FindString(got)
	}
	mustExec(t, db, ctx, "CREATE TABLE pk1 (t TEXT NOT NULL, v VARCHAR(50) NOT NULL)")
	mustExec(t, db, ctx, "ALTER TABLE pk1 ADD PRIMARY KEY (t(20))")
	if got, want := keyOf("pk1"), "PRIMARY KEY (`t`(20))"; got != want {
		t.Errorf("pk1 key = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE pk2 (id INT NOT NULL, v VARCHAR(50) NOT NULL)")
	mustExec(t, db, ctx, "ALTER TABLE pk2 ADD PRIMARY KEY (v(10) DESC, id)")
	if got, want := keyOf("pk2"), "PRIMARY KEY (`v`(10) DESC,`id`)"; got != want {
		t.Errorf("pk2 key = %s, want %s", got, want)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE pk2 DROP PRIMARY KEY, ADD PRIMARY KEY (v(5)), ADD COLUMN v INT"); err == nil {
		t.Fatal("ADD COLUMN v of an existing column succeeded")
	}
	if got, want := keyOf("pk2"), "PRIMARY KEY (`v`(10) DESC,`id`)"; got != want {
		t.Errorf("pk2 key after a failed ALTER = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "ALTER TABLE pk2 DROP COLUMN id")
	if got, want := keyOf("pk2"), "PRIMARY KEY (`v`(10) DESC)"; got != want {
		t.Errorf("pk2 key after DROP COLUMN id = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "ALTER TABLE pk2 DROP PRIMARY KEY, ADD PRIMARY KEY (v(5))")
	if got, want := keyOf("pk2"), "PRIMARY KEY (`v`(5))"; got != want {
		t.Errorf("pk2 key after replace = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE pk3 (t TEXT NOT NULL, v VARCHAR(5) NOT NULL)")
	for q, want := range map[string]string{
		"ALTER TABLE pk3 ADD PRIMARY KEY (t)":    "BLOB/TEXT column 't' used in key specification without a key length",
		"ALTER TABLE pk3 ADD PRIMARY KEY (v(6))": "Incorrect prefix key",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%s: got %v, want %s", q, err, want)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE pk3 ADD PRIMARY KEY (v(5))")
	if got, want := keyOf("pk3"), "PRIMARY KEY (`v`)"; got != want {
		t.Errorf("pk3 key = %s, want %s", got, want)
	}
}

var primaryKeyClause = regexp.MustCompile("PRIMARY KEY \\(.*\\)")

// TestShowIndexPrimaryKeyPartOptions pins MySQL 8.4: SHOW INDEX reports a
// primary key part's prefix (Sub_part) and DESC (Collation D); it showed
// every primary key part whole and ascending.
func TestShowIndexPrimaryKeyPartOptions(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE pk6 (t TEXT, n INT, PRIMARY KEY (t(20), n DESC))")
	rows, err := db.Query(ctx, "SHOW INDEX FROM pk6")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var parts []string
	for rows.Next() {
		vals := make([]interface{}, len(rows.Columns()))
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, fmt.Sprintf("%v %v %v", vals[4], vals[5], vals[7]))
	}
	if want := []string{"t A 20", "n D <nil>"}; strings.Join(parts, ";") != strings.Join(want, ";") {
		t.Errorf("SHOW INDEX parts = %v, want %v", parts, want)
	}
}
