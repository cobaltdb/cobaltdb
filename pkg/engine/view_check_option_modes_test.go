package engine

import (
	"context"
	"strings"
	"testing"
)

// A view's check option follows MySQL's rules through a chain of views:
// WITH [CASCADED] CHECK OPTION checks the view's WHERE and every view's
// below it, WITH LOCAL CHECK OPTION its own WHERE only, and a view without
// one only what a CASCADED view above it asks. Every WHERE of the chain
// was checked as soon as one view had a check option. The error names the
// view written, and a value the column refuses is reported first.
func TestViewCheckOptionModes(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		inner, outer string
		want         [3]bool // inserts of a = 0, 5, 15 succeed
	}{
		{"CASCADED", "", [3]bool{false, true, true}},
		{"LOCAL", "", [3]bool{false, true, true}},
		{"", "CASCADED", [3]bool{false, true, false}},
		{"", "LOCAL", [3]bool{true, true, false}},
		{"LOCAL", "LOCAL", [3]bool{false, true, false}},
		{"", "", [3]bool{true, true, true}},
	}
	opt := func(mode string) string {
		if mode == "" {
			return ""
		}
		return " WITH " + mode + " CHECK OPTION"
	}
	for _, c := range cases {
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, db, ctx,
			"CREATE TABLE wt (id INT PRIMARY KEY, a INT)",
			"CREATE VIEW w1 AS SELECT * FROM wt WHERE a > 1"+opt(c.inner),
			"CREATE VIEW w2 AS SELECT * FROM w1 WHERE a < 10"+opt(c.outer))
		for i, a := range []string{"0", "5", "15"} {
			_, err := db.Exec(ctx, "INSERT INTO w2 VALUES ("+a+", "+a+")")
			if ok := err == nil; ok != c.want[i] {
				t.Errorf("inner %q outer %q a=%s: err = %v", c.inner, c.outer, a, err)
			}
			if err != nil && !strings.Contains(err.Error(), "CHECK OPTION failed 'w2'") {
				t.Errorf("inner %q outer %q a=%s: err = %v", c.inner, c.outer, a, err)
			}
		}
		_ = db.Close()
	}

	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	execAll(t, db, ctx,
		"CREATE TABLE wt (id INT PRIMARY KEY, a INT)",
		"INSERT INTO wt VALUES (1, 5)",
		"CREATE VIEW w1 AS SELECT * FROM wt WHERE a > 1 WITH CHECK OPTION")
	for _, q := range []string{
		"INSERT INTO w1 VALUES (2, 'x')",
		"UPDATE w1 SET a = 'x'",
	} {
		if _, err := db.Exec(ctx, q); err == nil || strings.Contains(err.Error(), "CHECK OPTION") {
			t.Errorf("%s: err = %v", q, err)
		}
	}

	// The check reads the value the column stores: 2.5 is 3 in an INT.
	execAll(t, db, ctx, "CREATE VIEW w3 AS SELECT * FROM wt WHERE a < 3 WITH CHECK OPTION")
	if _, err := db.Exec(ctx, "INSERT INTO w3 VALUES (3, 2.5)"); err == nil || !strings.Contains(err.Error(), "CHECK OPTION failed 'w3'") {
		t.Errorf("2.5: err = %v", err)
	}
}

// A REPLACE through a view that would replace a row the view does not
// show fails with MySQL's 3059, with or without a check option.
func TestViewReplaceOfHiddenRow(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE wt (id INT PRIMARY KEY, a INT, u INT UNIQUE)",
		"INSERT INTO wt VALUES (1, 0, 10), (2, 5, 20)",
		"CREATE VIEW w1 AS SELECT * FROM wt WHERE a > 1")
	for _, q := range []string{
		"REPLACE INTO w1 VALUES (1, 7, 30)", // primary key of a hidden row
		"REPLACE INTO w1 VALUES (3, 7, 10)", // unique key of a hidden row
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "not in the view") {
			t.Errorf("%s: err = %v", q, err)
		}
	}
	execAll(t, db, ctx,
		"REPLACE INTO w1 VALUES (2, 7, 20)",
		"REPLACE INTO w1 VALUES (4, 7, 40)")
	if got := queryRowsText(t, db, ctx, "SELECT id, a, u FROM wt ORDER BY id"); got != "1,0,10 2,7,20 4,7,40" {
		t.Errorf("rows = %s", got)
	}
}

// A multi-table UPDATE writing a WITH CHECK OPTION view checks the rows it
// changes (1369); UPDATE IGNORE leaves the rows that would fail.
func TestMultiTableUpdateViewCheckOption(t *testing.T) {
	ctx := context.Background()
	setup := []string{
		"CREATE TABLE wt (id INT PRIMARY KEY, a INT)",
		"CREATE TABLE wu (id INT PRIMARY KEY, tid INT)",
		"INSERT INTO wt VALUES (1, 5), (2, 6)",
		"INSERT INTO wu VALUES (1, 1), (2, 2)",
		"CREATE VIEW w1 AS SELECT * FROM wt WHERE a > 1 WITH CHECK OPTION",
	}
	for _, c := range []struct{ q, want string }{
		{"UPDATE w1 x JOIN wu y ON x.id = y.tid SET x.a = y.id", "error"},
		{"UPDATE wu y JOIN w1 x ON x.id = y.tid SET x.a = 0 WHERE y.id = 2", "error"},
		{"UPDATE IGNORE w1 x JOIN wu y ON x.id = y.tid SET x.a = y.id", "1,5 2,2"},
		{"UPDATE w1 x JOIN wu y ON x.id = y.tid SET x.a = y.id + 5", "1,6 2,7"},
	} {
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, db, ctx, setup...)
		_, err = db.Exec(ctx, c.q)
		got := "error"
		if err == nil {
			got = queryRowsText(t, db, ctx, "SELECT id, a FROM wt ORDER BY id")
		} else if !strings.Contains(err.Error(), "CHECK OPTION failed 'w1'") {
			t.Errorf("%s: err = %v", c.q, err)
		}
		if got != c.want {
			t.Errorf("%s: got %s, want %s", c.q, got, c.want)
		}
		_ = db.Close()
	}
}

// A multi-table UPDATE may write a view over inner joins, as MySQL allows:
// the view's tables are joined in its place and SET changes one of them.
func TestMultiTableUpdateOfJoinView(t *testing.T) {
	ctx := context.Background()
	setup := []string{
		"CREATE TABLE wt (id INT PRIMARY KEY, a INT)",
		"CREATE TABLE wu (id INT PRIMARY KEY, tid INT, d VARCHAR(5))",
		"INSERT INTO wt VALUES (1, 1), (2, 2), (3, 3)",
		"INSERT INTO wu VALUES (1, 1, 'p'), (2, 2, 'q'), (3, 2, 'r')",
		"CREATE VIEW w3 AS SELECT wt.id, a, d FROM wt JOIN wu ON wt.id = wu.tid",
	}
	for _, c := range []struct{ q, check, want string }{
		{"UPDATE w3 x JOIN wu y ON x.id = y.tid SET x.a = 7", "SELECT id, a FROM wt ORDER BY id", "1,7 2,7 3,3"},
		{"UPDATE w3 x JOIN wu y ON x.id = y.tid SET x.d = 'z'", "SELECT id, d FROM wu ORDER BY id", "1,z 2,z 3,z"},
		{"UPDATE wu y JOIN w3 x ON x.id = y.tid SET x.a = y.id + 10 WHERE y.d <> 'p'", "SELECT id, a FROM wt ORDER BY id", "1,1 2,12 3,3"},
		{"UPDATE w3 x JOIN wu y ON x.id = y.tid SET x.a = 7, x.d = 'k'", "", "more than one base table"},
	} {
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, db, ctx, setup...)
		_, err = db.Exec(ctx, c.q)
		switch {
		case c.check == "":
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: err = %v", c.q, err)
			}
		case err != nil:
			t.Errorf("%s: %v", c.q, err)
		default:
			if got := queryRowsText(t, db, ctx, c.check); got != c.want {
				t.Errorf("%s: got %s, want %s", c.q, got, c.want)
			}
		}
		_ = db.Close()
	}
}

// INSERT ... ON DUPLICATE KEY UPDATE through a WITH CHECK OPTION view
// checks the proposed row and then, on a duplicate, the updated row; and
// VALUES() of a renamed view column reads its base column.
func TestViewUpsertCheckOption(t *testing.T) {
	ctx := context.Background()
	setup := []string{
		"CREATE TABLE wt (id INT PRIMARY KEY, a INT, b VARCHAR(5))",
		"INSERT INTO wt VALUES (1, NULL, 'a'), (2, 5, 'b')",
		"CREATE VIEW w1 AS SELECT * FROM wt WHERE a > 1 WITH CHECK OPTION",
		"CREATE VIEW w5 AS SELECT id, a AS x, b FROM wt WHERE a > 1 WITH CHECK OPTION",
	}
	for _, c := range []struct{ q, want string }{
		{"INSERT INTO w1 VALUES (1, 2.5, 'b') ON DUPLICATE KEY UPDATE b = VALUES(b)", "w1"},
		{"INSERT INTO w1 VALUES (1, 0, 'b') ON DUPLICATE KEY UPDATE a = 7", "w1"},
		{"INSERT INTO w1 VALUES (2, 3, 'b') ON DUPLICATE KEY UPDATE a = a - 5", "w1"},
		{"INSERT INTO w1 VALUES (2, 4, 'b') ON DUPLICATE KEY UPDATE a = VALUES(a) + 3", "1,<nil>,a 2,7,b"},
		{"INSERT INTO w5 VALUES (2, 7, 'b') ON DUPLICATE KEY UPDATE x = VALUES(x)", "1,<nil>,a 2,7,b"},
		{"INSERT INTO w5 VALUES (2, 7, 'b') ON DUPLICATE KEY UPDATE x = VALUES(x) - 9", "w5"},
		{"INSERT INTO w1 VALUES (2, 9, 'c') AS n ON DUPLICATE KEY UPDATE a = n.a - 9", "w1"},
		// A value its column refuses is reported before the check.
		{"INSERT INTO w1 VALUES (2, 7, 'b') ON DUPLICATE KEY UPDATE a = 'x'", "'x'"},
		// An update that changes nothing is not checked.
		{"INSERT INTO w1 VALUES (1, 4, 'b') ON DUPLICATE KEY UPDATE a = a + 1", "1,<nil>,a 2,5,b"},
	} {
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, db, ctx, setup...)
		_, err = db.Exec(ctx, c.q)
		if strings.HasPrefix(c.want, "'") {
			if err == nil || strings.Contains(err.Error(), "CHECK OPTION") {
				t.Errorf("%s: err = %v", c.q, err)
			}
		} else if strings.HasPrefix(c.want, "w") {
			if err == nil || !strings.Contains(err.Error(), "CHECK OPTION failed '"+c.want+"'") {
				t.Errorf("%s: err = %v", c.q, err)
			}
		} else if err != nil {
			t.Errorf("%s: %v", c.q, err)
		} else if got := queryRowsText(t, db, ctx, "SELECT id, a, b FROM wt ORDER BY id"); got != c.want {
			t.Errorf("%s: got %s, want %s", c.q, got, c.want)
		}
		_ = db.Close()
	}
}

// UPDATE ... ORDER BY ... LIMIT through a view checks only the rows it
// changes, and a multi-table UPDATE only the joined row whose values a
// changed row takes (the first match), as MySQL does: every matched row,
// or every joined pair, was checked.
func TestViewCheckOptionChecksChangedRowsOnly(t *testing.T) {
	ctx := context.Background()
	setup := []string{
		"CREATE TABLE wt (id INT PRIMARY KEY, a INT, b VARCHAR(5))",
		"CREATE TABLE wu (id INT PRIMARY KEY, tid INT)",
		"INSERT INTO wt VALUES (1, 5, 'c'), (2, 0, 'a'), (3, 2, 'a')",
		"INSERT INTO wu VALUES (1, 1), (2, 2), (3, 2)",
		"CREATE VIEW w1 AS SELECT * FROM wt WHERE a < 3 OR b = 'c' WITH CHECK OPTION",
	}
	for _, c := range []struct{ q, want string }{
		{"UPDATE w1 SET a = a + 1 ORDER BY a DESC, id LIMIT 1", "1,6 2,0 3,2"},
		{"UPDATE w1 SET a = a + 1 ORDER BY a, id LIMIT 1", "1,5 2,1 3,2"},
		{"UPDATE w1 SET a = a + 1 ORDER BY a DESC LIMIT 2", "error"},
		{"UPDATE w1 x JOIN wu y ON x.id = y.tid SET x.a = y.id", "1,1 2,2 3,2"},
		{"UPDATE w1 x JOIN wu y ON x.id = y.tid SET x.a = y.id + 1", "error"},
	} {
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, db, ctx, setup...)
		_, err = db.Exec(ctx, c.q)
		got := "error"
		if err == nil {
			got = queryRowsText(t, db, ctx, "SELECT id, a FROM wt ORDER BY id")
		} else if !strings.Contains(err.Error(), "CHECK OPTION failed 'w1'") {
			t.Errorf("%s: err = %v", c.q, err)
		}
		if got != c.want {
			t.Errorf("%s: got %s, want %s", c.q, got, c.want)
		}
		_ = db.Close()
	}
}
