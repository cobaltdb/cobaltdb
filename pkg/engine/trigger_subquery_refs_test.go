package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// NEW.col and OLD.col inside a subquery of a trigger statement were not
// substituted: they stayed column references and matched the subquery's
// own column of that name, so `(SELECT COUNT(*) FROM o WHERE o.cid =
// NEW.cid)` compared o.cid with itself and counted every row. And a
// multi-row INSERT fired its AFTER INSERT triggers once every row was in,
// so each firing saw the whole statement's rows; MySQL fires them row by
// row. Results are MySQL 8.4's, the same for one multi-row INSERT as for
// single-row ones.
func TestTriggerSubqueriesSeeNewAndOld(t *testing.T) {
	for _, disk := range []bool{false, true} { // direct and buffered insert paths
		for _, multi := range []bool{false, true} {
			t.Run(fmt.Sprintf("disk=%v/multirow=%v", disk, multi), func(t *testing.T) { testTriggerSubqueries(t, disk, multi) })
		}
	}
}

func testTriggerSubqueries(t *testing.T, disk, multiRow bool) {
	ctx := context.Background()
	path := ":memory:"
	if disk {
		path = filepath.Join(t.TempDir(), "t.db")
	}
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE c (id INT PRIMARY KEY, n INT, mx INT)",
		"CREATE TABLE o (id INT PRIMARY KEY, cid INT, amt INT)",
		"CREATE TABLE lg (id INT PRIMARY KEY AUTO_INCREMENT, cid INT, n INT, e INT)",
		"INSERT INTO c VALUES (7, 0, 0), (8, 0, 0), (9, 0, 0)",
		// Scalar subqueries and a nested EXISTS reading NEW.
		"CREATE TRIGGER o_ai AFTER INSERT ON o FOR EACH ROW INSERT INTO lg (cid, n, e) VALUES (NEW.cid, (SELECT COUNT(*) FROM o WHERE o.cid = NEW.cid), (SELECT COUNT(*) FROM c WHERE EXISTS (SELECT 1 FROM o WHERE o.cid = c.id AND o.amt > NEW.amt)))",
		// OLD in an UPDATE's SET subquery.
		"CREATE TRIGGER o_ad AFTER DELETE ON o FOR EACH ROW UPDATE c SET n = (SELECT COUNT(*) FROM o WHERE o.cid = OLD.cid) WHERE c.id = OLD.cid",
		// SET NEW.col from a subquery reading OLD.
		"CREATE TRIGGER o_bu BEFORE UPDATE ON o FOR EACH ROW SET NEW.amt = NEW.amt + (SELECT COUNT(*) FROM o WHERE o.cid = OLD.cid AND o.id <> OLD.id)",
		// NEW inside an IN subquery nested in a scalar subquery.
		"CREATE TRIGGER o_au AFTER UPDATE ON o FOR EACH ROW UPDATE c SET mx = (SELECT MAX(amt) FROM o WHERE o.cid IN (SELECT cid FROM lg WHERE lg.cid = NEW.cid)) WHERE c.id = NEW.cid",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	inserts := []string{
		"INSERT INTO o VALUES (1, 7, 10)",
		"INSERT INTO o VALUES (2, 7, 20)",
		"INSERT INTO o VALUES (3, 7, 5)",
		"INSERT INTO o VALUES (4, 8, 1)",
		"INSERT INTO o VALUES (5, 7, 30)",
	}
	if multiRow {
		inserts = []string{"INSERT INTO o VALUES (1, 7, 10), (2, 7, 20), (3, 7, 5), (4, 8, 1), (5, 7, 30)"}
	}
	for _, q := range append(inserts,
		"INSERT INTO o VALUES (6, 9, 2)",
		"UPDATE o SET amt = amt + 1 WHERE id IN (1, 4)",
		"DELETE FROM o WHERE id = 2",
	) {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT cid, n, e FROM lg ORDER BY id", "7:1:0,7:2:0,7:3:1,8:1:1,7:4:0,9:1:1"},
		{"SELECT id, n, mx FROM c ORDER BY id", "7:3:30,8:0:2,9:0:0"},
		{"SELECT id, amt, NULL FROM o ORDER BY id", "1:14,3:5,4:2,5:30,6:2"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		var out []string
		for rows.Next() {
			var a, b, x interface{}
			if err := rows.Scan(&a, &b, &x); err != nil {
				t.Fatal(err)
			}
			if x == nil {
				out = append(out, fmt.Sprintf("%v:%v", a, b))
			} else {
				out = append(out, fmt.Sprintf("%v:%v:%v", a, b, x))
			}
		}
		rows.Close()
		if got := strings.Join(out, ","); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}

// Row triggers fire as each row is written, as in MySQL: a trigger
// reading the table sees the rows the statement wrote before it. AFTER
// UPDATE triggers of a multi-row UPDATE used to run after every row was
// written. The log is MySQL 8.4's. (BEFORE UPDATE triggers still all run
// before the first row is written.)
func TestRowTriggersFireRowByRow(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk=%v", disk), func(t *testing.T) {
			ctx := context.Background()
			path := ":memory:"
			if disk {
				path = filepath.Join(t.TempDir(), "t.db")
			}
			db, err := Open(path, DefaultOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, q := range []string{
				"CREATE TABLE o (id INT PRIMARY KEY, cid INT, amt INT)",
				"CREATE TABLE lg (id INT PRIMARY KEY AUTO_INCREMENT, ev VARCHAR(10), k INT, n INT, s INT)",
				"INSERT INTO o VALUES (1, 7, 10), (2, 7, 20), (3, 7, 5), (4, 8, 1), (5, 7, 30), (6, 8, 3)",
				"CREATE TRIGGER o_au AFTER UPDATE ON o FOR EACH ROW INSERT INTO lg (ev, k, n, s) VALUES ('au', NEW.id, (SELECT COUNT(*) FROM o WHERE o.amt > 100), (SELECT SUM(amt) FROM o))",
				"CREATE TRIGGER o_bd BEFORE DELETE ON o FOR EACH ROW INSERT INTO lg (ev, k, n, s) VALUES ('bd', OLD.id, (SELECT COUNT(*) FROM o), (SELECT SUM(amt) FROM o))",
				"CREATE TRIGGER o_ad AFTER DELETE ON o FOR EACH ROW INSERT INTO lg (ev, k, n, s) VALUES ('ad', OLD.id, (SELECT COUNT(*) FROM o), (SELECT SUM(amt) FROM o))",
				"CREATE TRIGGER o_bi BEFORE INSERT ON o FOR EACH ROW INSERT INTO lg (ev, k, n, s) VALUES ('bi', NEW.id, (SELECT COUNT(*) FROM o), (SELECT SUM(amt) FROM o))",
				"UPDATE o SET amt = amt + 100 WHERE cid = 7",
				"DELETE FROM o WHERE cid = 8",
				"INSERT INTO o VALUES (10, 9, 1), (11, 9, 2)",
			} {
				if _, err := db.Exec(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			rows, err := db.Query(ctx, "SELECT ev, k, n, s FROM lg ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			for rows.Next() {
				var a, b, c, d interface{}
				if err := rows.Scan(&a, &b, &c, &d); err != nil {
					t.Fatal(err)
				}
				out = append(out, fmt.Sprintf("%v:%v:%v:%v", a, b, c, d))
			}
			rows.Close()
			want := "au:1:1:169 au:2:2:269 au:3:3:369 au:5:4:469 bd:4:6:469 ad:4:5:468 bd:6:5:468 ad:6:4:465 bi:10:4:465 bi:11:5:466"
			if got := strings.Join(out, " "); got != want {
				t.Errorf("trigger log\n got %s\nwant %s", got, want)
			}
		})
	}
}
