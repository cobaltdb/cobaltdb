package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDatetimeFractionComparisons pins MySQL 8.4's comparison of
// DATETIME(fsp)/TIMESTAMP columns with date-time strings written with
// another number of fractional digits. The column holds exactly fsp
// digits ('... 09.000'), and the strings were compared as text, so
// dt = '... 09', dt = '... 09.12300' and dt <= '... 09.1000' missed the
// rows they name. MySQL compares at full precision: '... 09.1234' equals
// no DATETIME(3) value.
func TestDatetimeFractionComparisons(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE fr (id INT PRIMARY KEY, dt DATETIME(3), plain DATETIME(3), t2 TIMESTAMP, KEY(dt))")
	mustExec(t, db, ctx, "INSERT INTO fr VALUES (1, '2024-05-06 07:08:09', '2024-05-06 07:08:09', '2024-05-06 07:08:09'), (2, '2024-05-06 07:08:09.1', '2024-05-06 07:08:09.1', NULL), (3, '2024-05-06 07:08:09.123', '2024-05-06 07:08:09.123', NULL)")
	for _, col := range []string{"dt", "plain"} {
		checks := []struct{ where, want string }{
			{col + " = '2024-05-06 07:08:09'", "1"},
			{col + " = '2024-05-06 07:08:09.0'", "1"},
			{col + " = '2024-05-06 07:08:09.12300'", "3"},
			{col + " IN ('2024-05-06 07:08:09.10', '2024-05-06 07:08:09.1230')", "2;3"},
			{col + " > '2024-05-06 07:08:09.1'", "3"},
			{col + " <= '2024-05-06 07:08:09.1000'", "1;2"},
			{col + " BETWEEN '2024-05-06 07:08:09.1' AND '2024-05-06 07:08:09.1230'", "2;3"},
			{col + " = '2024-05-06 07:08:09.1234'", ""},
			{col + " > '2024-05-06 07:08:09.1226'", "3"},
		}
		for _, c := range checks {
			if got := rowsToStr(t, db, ctx, "SELECT id FROM fr WHERE "+c.where+" ORDER BY id"); got != c.want {
				t.Errorf("WHERE %s: %q, want %q", c.where, got, c.want)
			}
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM fr WHERE t2 = '2024-05-06 07:08:09.000'"); got != "1" {
		t.Errorf("TIMESTAMP = '... 09.000': %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM fr WHERE t2 = '2024-05-06 07:08:09.4'"); got != "" {
		t.Errorf("TIMESTAMP = '... 09.4': %q, want no row", got)
	}
}

// TestEnumInMixedList pins MySQL's ENUM IN a list mixing numbers and
// strings: each number compares with the ENUM's position, each string with
// its text. Placeholders bound to numbers (cat IN (?, ?) with 'a' and 2)
// and number expressions were compared with the text only.
func TestEnumInMixedList(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE em (id INT PRIMARY KEY, cat ENUM('a','b','c'))")
	mustExec(t, db, ctx, "INSERT INTO em VALUES (1,'a'),(2,'b'),(3,'c'),(4,NULL)")
	checks := []struct {
		sql  string
		args []interface{}
		want string
	}{
		{"SELECT id FROM em WHERE cat IN (?, ?) ORDER BY id", []interface{}{"a", 2}, "1;2"},
		{"SELECT id FROM em WHERE cat NOT IN (?, ?) ORDER BY id", []interface{}{"a", 2}, "3"},
		{"SELECT id FROM em WHERE cat IN (1+1, 'c') ORDER BY id", nil, "2;3"},
		{"SELECT id, cat IN ('x', 3), cat IN (NULL, 1) FROM em ORDER BY id", nil, "1|false|true;2|false|NULL;3|true|NULL;4|NULL|NULL"},
	}
	for _, c := range checks {
		rows, err := db.Query(ctx, c.sql, c.args...)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		got := enumRowsText(t, rows)
		if got != c.want {
			t.Errorf("%s %v: %s, want %s", c.sql, c.args, got, c.want)
		}
	}
}

// enumRowsText is rowsToStr for a query already run (with arguments).
func enumRowsText(t *testing.T, rows *engine.Rows) string {
	t.Helper()
	defer func() { _ = rows.Close() }()
	cols := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		cells := make([]string, len(vals))
		for i, v := range vals {
			if v == nil {
				cells[i] = "NULL"
			} else {
				cells[i] = fmt.Sprintf("%v", v)
			}
		}
		out = append(out, strings.Join(cells, "|"))
	}
	return strings.Join(out, ";")
}
