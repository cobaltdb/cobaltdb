package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// '#' starts a line comment in MySQL. It was an illegal token, so Kimai's
// installer stopped at a migration that executes "#prevent empty warning"
// (the comment-only case is pkg/protocol's
// TestCommentOnlyQueryHashComments). Expected results are MySQL 8.4's.
func TestHashLineComments(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE h (id INT PRIMARY KEY, s VARCHAR(10)) # trailing comment",
		"# leading comment\nINSERT INTO h VALUES (1, 'a#b')",
		"INSERT INTO h VALUES (2, `#`) # not a column",
	} {
		_, err := db.Exec(ctx, s)
		if s[0] == 'I' && s[len(s)-1] == 'n' {
			if err == nil {
				t.Errorf("%q: backquoted # should name a missing column", s)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%q: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT id, s FROM h # comment", "1|a#b"},
		{"SELECT s FROM h WHERE s LIKE '%#%' # x", "a#b"},
		{"SELECT 1 #, 2\n+ 1", "2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%q: got %s, want %s", tc.q, got, tc.want)
		}
	}
}

// DROP PRIMARY KEY, ADD PRIMARY KEY (...) in one ALTER TABLE is one key
// change in MySQL. Run one after the other, the DROP left the
// AUTO_INCREMENT column the same statement added without a key and failed
// (Kimai's migration adding an id to kimai2_users_teams). Expected values
// are MySQL 8.4's: existing rows are numbered in old key order.
func TestReplacePrimaryKeyInOneAlter(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE ut (user_id INT NOT NULL, team_id INT NOT NULL, PRIMARY KEY (user_id, team_id))",
		"INSERT INTO ut VALUES (5, 1), (3, 2), (4, 1)",
		"ALTER TABLE ut ADD id INT AUTO_INCREMENT NOT NULL, ADD teamlead TINYINT(1) DEFAULT 0 NOT NULL, DROP PRIMARY KEY, ADD PRIMARY KEY (id)",
		"CREATE UNIQUE INDEX uniq_ut ON ut (user_id, team_id)",
		"INSERT INTO ut (user_id, team_id) VALUES (9, 9)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, user_id, team_id, teamlead FROM ut ORDER BY id"), "1|3|2|0;2|4|1|0;3|5|1|0;4|9|9|0"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ut (id, user_id, team_id) VALUES (1, 7, 7)"); err == nil {
		t.Error("duplicate id accepted: id is not the primary key")
	}
	if _, err := db.Exec(ctx, "INSERT INTO ut (user_id, team_id) VALUES (5, 1)"); err == nil {
		t.Error("duplicate (user_id, team_id) accepted")
	}
	// Without an ADD PRIMARY KEY the DROP still fails as in MySQL (1075).
	if _, err := db.Exec(ctx, "ALTER TABLE ut ADD teamlead2 INT, DROP PRIMARY KEY"); err == nil {
		t.Error("dropping the key of the AUTO_INCREMENT column succeeded")
	}
}

// information_schema and SHOW CREATE TABLE name floating-point columns as
// MySQL does: REAL and DOUBLE PRECISION are double, FLOAT(p) is double
// past 24 bits (Kimai's DOUBLE PRECISION rates read "double precision").
// Expected values are MySQL 8.4's.
func TestFloatingPointColumnTypeNames(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE dp (a DOUBLE PRECISION NOT NULL, b DOUBLE PRECISION(10,2), c REAL, d FLOAT(30), e FLOAT(10), f FLOAT(7,3), g DOUBLE, h FLOAT, i REAL(8,2) UNSIGNED)"); err != nil {
		t.Fatal(err)
	}
	got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'dp' ORDER BY ORDINAL_POSITION")
	want := "a|double|double|22|NULL;b|double(10,2)|double|10|2;c|double|double|22|NULL;d|double|double|22|NULL;e|float|float|12|NULL;f|float(7,3)|float|7|3;g|double|double|22|NULL;h|float|float|12|NULL;i|double(8,2) unsigned|double|8|2"
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
