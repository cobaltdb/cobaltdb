package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Zero dates and dates with a zero month or day written to DATETIME(fsp)
// and TIMESTAMP(fsp) columns outside strict mode are stored as MySQL 8.4
// stores them: with exactly fsp fractional digits, the fraction rounded,
// and the zero date-time when the rounding carries into the second.
// '0000-00-00 00:00:00' was stored with its zeros written twice
// ('... 00:00:00.000.000'), refused values became a zero date without the
// column's digits, and d = 0 missed the zero dates of a DATETIME(2).
func TestZeroDateFractionsAsMySQL(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rowsOf := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(rows.Columns()))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return strings.Join(out, "\n")
	}
	exec("SET sql_mode = ''")
	exec("CREATE TABLE zd (id INT PRIMARY KEY, a DATETIME(2), b DATETIME, c TIMESTAMP(3) NULL, e DATETIME(6))")
	exec(`INSERT INTO zd VALUES
		(1, '0000-00-00 00:00:00', '0000-00-00 00:00:00.7', '0000-00-00 00:00:00', '0000-00-00'),
		(2, 'junk', '2024-00-10 23:59:59.5', '0000-00-00 10:20:30', 'junk'),
		(3, '2024-00-10 01:02:03.456', '2024-01-00 12:00:00.4', '2024-02-30 10:00:00', '0000-01-01 00:00:00.5'),
		(4, '2024-00-10 23:59:59.999', '0000-00-00 10:20:30', NULL, '0000-00-00 00:00:00.0000004')`)
	want := strings.Join([]string{
		"1|0000-00-00 00:00:00.00|0000-00-00 00:00:00|0000-00-00 00:00:00.000|0000-00-00 00:00:00.000000",
		"2|0000-00-00 00:00:00.00|0000-00-00 00:00:00|0000-00-00 00:00:00.000|0000-00-00 00:00:00.000000",
		"3|2024-00-10 01:02:03.46|2024-01-00 12:00:00|0000-00-00 00:00:00.000|0000-01-01 00:00:00.500000",
		"4|0000-00-00 00:00:00.00|0000-00-00 10:20:30|<nil>|0000-00-00 00:00:00.000000",
	}, "\n")
	if got := rowsOf("SELECT id, a, b, c, e FROM zd ORDER BY id"); got != want {
		t.Errorf("stored values:\n%s\nwant\n%s", got, want)
	}
	exec("UPDATE zd SET c = '0000-00-00 00:00:00' WHERE id = 4")
	exec("UPDATE zd SET c = c, e = e") // written again, still one fraction
	if got := rowsOf("SELECT c, e FROM zd WHERE id = 4"); got != "0000-00-00 00:00:00.000|0000-00-00 00:00:00.000000" {
		t.Errorf("rewritten zero dates: %s", got)
	}
	if got := rowsOf("SELECT id FROM zd WHERE a = 0 ORDER BY id"); got != "1\n2\n4" {
		t.Errorf("a = 0: %q", got)
	}
	exec("CREATE INDEX za ON zd (a)")
	if got := rowsOf("SELECT id FROM zd WHERE a = 0 ORDER BY id"); got != "1\n2\n4" {
		t.Errorf("a = 0 through an index: %q", got)
	}
	exec("CREATE TABLE zf (id INT PRIMARY KEY, d DATETIME(3), KEY (d))")
	exec("INSERT INTO zf VALUES (1, '2024-01-31 00:00:00'), (2, '2024-01-31 10:11:12.5'), (3, '2024-01-31 10:11:12')")
	for q, want := range map[string]string{
		"SELECT id FROM zf WHERE d = 20240131 ORDER BY id":                          "1",
		"SELECT id FROM zf WHERE d IN (20240131, 20240131101112) ORDER BY id":       "1\n3",
		"SELECT id FROM zf WHERE d BETWEEN 20240131 AND 20240131101112 ORDER BY id": "1\n3",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}

// Comparisons of date-times MySQL 8.4 answers so: a string compared with
// a CAST AS DATE is read as a DATETIME once either side is a constant (it
// was cut to its date, and a DATETIME column compared with such a cast
// matched every time of the day), columns of two precisions join, and a
// number with a fraction (also a DECIMAL past a double's digits) is the
// column's value rounded to its digits.
func TestTemporalComparisonsAsMySQL(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		"CREATE TABLE t2 (id INT PRIMARY KEY, d DATETIME, d3 DATETIME(3), ts TIMESTAMP(6) NULL, s VARCHAR(30))",
		`INSERT INTO t2 VALUES (1, '2024-01-31 00:00:00', '2024-01-31 00:00:00', '2024-01-31 00:00:00', '2024-01-31'),
			(2, '2024-01-31 10:11:12', '2024-01-31 10:11:12.5', '2024-01-31 10:11:12.123456', '2024-01-31 10:11:12')`,
		"CREATE TABLE t3 (id INT PRIMARY KEY, d3 DATETIME(3), ts TIMESTAMP(6) NULL, KEY (d3), KEY (ts))",
		"INSERT INTO t3 SELECT id, d3, ts FROM t2",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT CAST('2024-01-31' AS DATE) = '2024-01-31 10:11:12', CAST('2024-01-31' AS DATE) = '2024-1-31', CAST('2024-01-31' AS DATE) < '2024-01-31 00:00:01'", "0|1|1"},
		{"SELECT CAST('2024-01-31 10:11:12.5' AS DATETIME) = '2024-01-31 10:11:12.5', CAST('2024-01-31' AS DATE) IN ('2024-01-31 10:11:12', '2024-1-31')", "0|1"},
		{"SELECT id FROM t2 WHERE d = CAST('2024-01-31' AS DATE)", "1"},
		{"SELECT id FROM t2 WHERE d3 > CAST('2024-01-31' AS DATE)", "2"},
		{"SELECT id FROM t2 WHERE s = CAST('2024-01-31' AS DATE)", "1"},
		{"SELECT id FROM t2 WHERE CAST(d AS DATE) = s", "1,2"},
		{"SELECT id FROM t2 WHERE d BETWEEN CAST('2024-01-31' AS DATE) AND CAST('2024-01-31' AS DATE)", "1"},
		{"SELECT a.id, b.id FROM t2 a JOIN t2 b ON a.d = b.d3", "1|1"},
		{"SELECT a.id, b.id FROM t2 a JOIN t2 b ON a.d3 = b.ts", "1|1"},
		{"SELECT id FROM t2 WHERE ts = 20240131101112.123456", "2"},
		{"SELECT id FROM t2 WHERE d3 = 20240131101112.4999", "2"},
		{"SELECT id FROM t2 WHERE d3 > 20240131101112.4999", ""},
		{"SELECT id FROM t2 WHERE d3 IN (20240131101112.5, 20240131)", "1,2"},
		{"SELECT id FROM t3 WHERE ts = 20240131101112.1234564", "2"},
		{"SELECT id FROM t3 WHERE d3 = 20240131101112.5001", "2"},
		{"SELECT id FROM t3 WHERE d3 = 20240131.5", "1"},
	} {
		rows, err := db.Query(ctx, tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(rows.Columns()))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				switch x := v.(type) {
				case bool:
					parts[i] = "0"
					if x {
						parts[i] = "1"
					}
				default:
					parts[i] = fmt.Sprint(v)
				}
			}
			got = append(got, strings.Join(parts, "|"))
		}
		rows.Close()
		if g := strings.Join(got, ","); g != tc.want {
			t.Errorf("%s: %q, want %q", tc.q, g, tc.want)
		}
	}
}

// Fractional digits of TIME columns and set operations as MySQL 8.4 has
// them: a constant compared with a TIME(fsp) column is rounded to fsp
// (only constants of one kind in an IN list; another column keeps its
// digits), TIME columns of two precisions compare and join equal, and a
// set operation column of DATETIME and DATETIME(3) (or TIME and TIME(1))
// values is the wider type, so '... 00:00:00' and '... 00:00:00.000' are
// one row.
func TestTimeAndSetOpDigitsAsMySQL(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		"CREATE TABLE tp (id INT PRIMARY KEY, d DATETIME, d3 DATETIME(3), t1 TIME(1), t TIME)",
		`INSERT INTO tp VALUES (1, '2024-01-31 00:00:00', '2024-01-31 00:00:00', '10:00:00', '10:00:00'),
			(2, '2024-01-31 10:11:12', '2024-01-31 10:11:12.000', '10:00:00.5', '10:00:01'),
			(3, '2024-02-01 00:00:00', '2024-01-31 10:11:12.250', '-01:00:00.5', '-01:00:00')`,
		"CREATE TABLE tq (id INT PRIMARY KEY, t1 TIME(1), t TIME, KEY (t1), KEY (t))",
		"INSERT INTO tq SELECT id, t1, t FROM tp",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT id FROM tp WHERE t1 = '10:00:00.47'", "2"},
		{"SELECT id FROM tp WHERE t1 = 100000.47", "2"},
		{"SELECT id FROM tp WHERE t = 100001.4", "2"},
		{"SELECT id FROM tp WHERE t > '10:00:00.4'", "2"},
		{"SELECT id FROM tp WHERE t1 = '-1:00:00.46'", "3"},
		{"SELECT id FROM tp WHERE t1 BETWEEN '10:00:00.46' AND '10:00:00.46'", "2"},
		{"SELECT id FROM tp WHERE t IN ('10:00:00.5', '09:00')", "2"},
		{"SELECT id FROM tp WHERE t IN ('10:00:00.5', 100000)", "1"},
		{"SELECT id FROM tp WHERE t1 IN (t, '10:00:00.47')", "1"},
		{"SELECT id FROM tp WHERE t = t1", "1"},
		{"SELECT id FROM tq WHERE t1 = '10:00:00.47'", "2"},
		{"SELECT id FROM tq WHERE t = 100000.5", "2"},
		{"SELECT a.id, b.id FROM tq a JOIN tq b ON a.t = b.t1 ORDER BY 1", "1|1"},
		{"SELECT d FROM tp UNION SELECT d3 FROM tp ORDER BY 1", "2024-01-31 00:00:00.000,2024-01-31 10:11:12.000,2024-01-31 10:11:12.250,2024-02-01 00:00:00.000"},
		{"SELECT COUNT(*) FROM (SELECT d x FROM tp UNION SELECT d3 FROM tp) u", "4"},
		{"SELECT x, COUNT(*) FROM (SELECT d x FROM tp UNION ALL SELECT d3 FROM tp) u GROUP BY x ORDER BY 1 LIMIT 1", "2024-01-31 00:00:00.000|2"},
		{"SELECT t1 FROM tp UNION SELECT t FROM tp ORDER BY 1", "-01:00:00.5,-01:00:00.0,10:00:00.0,10:00:00.5,10:00:01.0"},
		{"SELECT COUNT(*) FROM (SELECT t1 FROM tp INTERSECT SELECT t FROM tp) u", "1"},
	} {
		rows, err := db.Query(ctx, tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(rows.Columns()))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			got = append(got, strings.Join(parts, "|"))
		}
		rows.Close()
		if g := strings.Join(got, ","); g != tc.want {
			t.Errorf("%s: %q, want %q", tc.q, g, tc.want)
		}
	}
}
