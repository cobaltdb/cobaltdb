package engine

import (
	"context"
	"strings"
	"testing"
)

// A bare ORDER BY or GROUP BY name that names two different select items
// is 1052, as MySQL's find_item_in_list reports it; the same column twice,
// or an expression with the name as its alias, is no ambiguity.
func TestOrderGroupNameAmbiguity(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"CREATE TABLE u (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 5), (2, 6)",
		"INSERT INTO u VALUES (1, 8), (2, 7)")
	for q, want := range map[string]string{
		"SELECT id AS v, v FROM t ORDER BY v":                               "v in order clause",
		"SELECT id, v AS id FROM t ORDER BY id":                             "id in order clause",
		"SELECT t.v, u.v FROM t JOIN u USING (id) ORDER BY v":               "v in order clause",
		"SELECT * FROM t JOIN u USING (id) ORDER BY v":                      "v in order clause",
		"SELECT t.*, u.* FROM t JOIN u ON t.id = u.id ORDER BY id":          "id in order clause",
		"SELECT t.v AS x, u.v AS w FROM t JOIN u ON t.id = u.id ORDER BY v": "v in order clause",
		"SELECT t.id AS v, u.v FROM t JOIN u ON t.id = u.id GROUP BY v":     "v in group statement",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "ambiguous column name: "+want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT v, v FROM t ORDER BY v":                            "5,5 6,6",
		"SELECT id AS v, id AS v FROM t ORDER BY v DESC":           "2,2 1,1",
		"SELECT t.v, u.v AS w FROM t JOIN u USING (id) ORDER BY v": "5,8 6,7",
		"SELECT t.id, u.v FROM t JOIN u ON t.id = u.id ORDER BY v": "2,7 1,8",
		"SELECT id AS v, v + 0 AS v FROM t ORDER BY v":             "1,5 2,6",
		"SELECT id FROM t JOIN u USING (id) ORDER BY id DESC":      "2 1",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}

// UPDATE, DELETE and INSERT ... SELECT of a MySQL session refuse a
// comparison of a temporal column with a string of no date: 1292 in a
// strict session (IN items and BETWEEN bounds too), 1525 otherwise.
func TestDataChangeTemporalConstants(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t (id INT PRIMARY KEY, d DATE, dt DATETIME, v INT)",
		"INSERT INTO t VALUES (1, '2012-12-01', '2012-12-01 00:00:00', 5)")
	for q, want := range map[string]string{
		"UPDATE t SET v = 1 WHERE d = 'abc'":                      "Incorrect date value: 'abc' for column 'd' at row 1",
		"UPDATE t SET v = 1 WHERE dt > 'abc'":                     "Incorrect datetime value: 'abc' for column 'dt' at row 1",
		"DELETE FROM t WHERE d = ''":                              "Incorrect date value: '' for column 'd' at row 1",
		"UPDATE t SET v = 1 WHERE d IN ('abc')":                   "Incorrect date value: 'abc' for column 'd' at row 1",
		"UPDATE t SET v = 1 WHERE d BETWEEN 'abc' AND 'z'":        "Incorrect date value: 'abc' for column 'd' at row 1",
		"INSERT INTO t SELECT 3, d, dt, v FROM t WHERE d = 'abc'": "Incorrect date value: 'abc' for column 'd' at row 1",
		"UPDATE IGNORE t SET v = 1 WHERE d = 'abc'":               "Incorrect DATE value: 'abc'",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE t SET v = 2 WHERE d = '12121'"); err != nil {
		t.Fatal(err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT v FROM t"); got != "2" {
		t.Errorf("digit text update: got %q", got)
	}
	execAll(t, db, ctx, "SET sql_mode = ''")
	if _, err := db.Exec(ctx, "UPDATE t SET v = 1 WHERE d = 'abc'"); err == nil || !strings.Contains(err.Error(), "Incorrect DATE value: 'abc'") {
		t.Errorf("non-strict UPDATE: %v", err)
	}
	if _, err := db.Exec(ctx, "UPDATE t SET v = 3 WHERE d IN ('abc', '2012-12-01')"); err != nil {
		t.Errorf("non-strict IN: %v", err)
	}
}
