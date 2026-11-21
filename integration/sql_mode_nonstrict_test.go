package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// PrestaShop's installer runs `SET SESSION sql_mode = ”` and then inserts
// rows that leave NOT NULL columns without defaults out, which MySQL
// accepts without strict mode (the implicit default is stored, with a
// warning); CobaltDB was always strict and failed with 1364. Non-strict
// writes (and INSERT/UPDATE IGNORE) now store MySQL's nearest value; the
// expected rows are MySQL 8.4's.
func TestNonStrictSQLModeWrites(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	exec := func(s string) error {
		_, err := db.Exec(ctx, s)
		return err
	}
	mustExec := func(s string) {
		t.Helper()
		if err := exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	rows := func(q string) string {
		t.Helper()
		r, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		cols := r.Columns()
		var out []string
		for r.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				parts = append(parts, fmt.Sprint(v))
			}
			out = append(out, strings.Join(parts, ","))
		}
		return strings.Join(out, "|")
	}

	mustExec("CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, n INT NOT NULL, s VARCHAR(3) NOT NULL, d DATETIME NOT NULL, " +
		"dt DATE, ti TINYINT, e ENUM('a','b') NOT NULL, dec2 DECIMAL(5,2) NOT NULL, u INT UNSIGNED, txt TEXT NOT NULL)")
	// Strict by default: an omitted NOT NULL column without a default fails.
	if err := exec("INSERT INTO t (txt) VALUES ('x')"); err == nil {
		t.Fatal("strict mode accepted a row without a value for n")
	}
	mustExec("SET SESSION sql_mode = ''")
	mustExec("INSERT INTO t (txt) VALUES ('x')")
	mustExec("INSERT INTO t (n, s, d, dt, ti, e, dec2, u, txt) VALUES ('', 'abcdef', '2024-13-45', 'garbage', 300, 'zz', 12345.678, -5, 'y')")
	mustExec("INSERT INTO t (n, txt) VALUES ('12abc', 'z')")
	mustExec("INSERT INTO t (n, txt) VALUES (NULL, 'm1'), (5, 'm2')")
	// A single-row INSERT of NULL into a NOT NULL column fails even so.
	if err := exec("INSERT INTO t (n, txt) VALUES (NULL, 'single')"); err == nil || !strings.Contains(err.Error(), "cannot be null") {
		t.Fatalf("single-row NULL insert: %v, want a NOT NULL error", err)
	}
	mustExec("UPDATE t SET s = NULL WHERE txt = 'x'")
	mustExec("UPDATE t SET dec2 = -99999 WHERE txt = 'm2'")
	// Division by zero is NULL without strict mode, then the default here.
	mustExec("UPDATE t SET n = 1/0 WHERE txt = 'm1'")
	want := "1,0,,0000-00-00 00:00:00,<nil>,<nil>,a,0,<nil>,x" +
		"|2,0,abc,0000-00-00 00:00:00,0000-00-00,127,,999.99,0,y" +
		"|3,12,,0000-00-00 00:00:00,<nil>,<nil>,a,0,<nil>,z" +
		"|4,0,,0000-00-00 00:00:00,<nil>,<nil>,a,0,<nil>,m1" +
		"|5,5,,0000-00-00 00:00:00,<nil>,<nil>,a,-999.99,<nil>,m2"
	if got := rows("SELECT id, n, s, d, dt, ti, e, dec2, u, txt FROM t ORDER BY id"); got != want {
		t.Errorf("non-strict rows:\n got %s\nwant %s", got, want)
	}
	mustExec("CREATE TABLE src (a INT)")
	mustExec("INSERT INTO src VALUES (NULL)")
	mustExec("INSERT INTO t (n, txt) SELECT a, 'sel' FROM src")
	if got := rows("SELECT n FROM t WHERE txt = 'sel'"); got != "0" {
		t.Errorf("INSERT ... SELECT NULL into NOT NULL: %s, want 0", got)
	}

	// Every out-of-range YEAR is 0000 (3000 was clamped to 2155).
	mustExec("CREATE TABLE yr (id INT PRIMARY KEY, y YEAR)")
	mustExec("INSERT INTO yr VALUES (1, 3000), (2, 1800), (3, 2156), (4, 'abc'), (5, 2024)")
	if got := rows("SELECT id, y + 0 FROM yr ORDER BY id"); got != "1,0|2,0|3,0|4,0|5,2024" {
		t.Errorf("non-strict YEAR: %s", got)
	}

	// '' and 'abc' for an AUTO_INCREMENT column are 0: a new id
	// (PrestaShop inserts '' ids).
	mustExec("CREATE TABLE r (id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, v INT)")
	mustExec("INSERT INTO r VALUES ('', 1), ('', 2)")
	mustExec("INSERT INTO r VALUES ('abc', 3)")
	mustExec("INSERT INTO r VALUES ('7x', 4)")
	if got := rows("SELECT * FROM r ORDER BY id"); got != "1,1|2,2|3,3|7,4" {
		t.Errorf("AUTO_INCREMENT from strings: %s", got)
	}

	// IGNORE stores the nearest value in strict mode too.
	mustExec("SET SESSION sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'")
	if err := exec("INSERT INTO t (txt) VALUES ('strict')"); err == nil {
		t.Fatal("strict mode again: omitted NOT NULL column accepted")
	}
	mustExec("INSERT INTO r VALUES ('0', 5)") // '0' is 0 in strict mode too
	if err := exec("INSERT INTO r VALUES ('', 6)"); err == nil {
		t.Error("strict mode accepted '' for an integer column")
	}
	mustExec("CREATE TABLE ig (id INT AUTO_INCREMENT PRIMARY KEY, n INT NOT NULL, s VARCHAR(3), u TINYINT UNSIGNED, e ENUM('a','b'))")
	mustExec("INSERT IGNORE INTO ig (n) VALUES (NULL)")
	mustExec("INSERT IGNORE INTO ig (n, s, u, e) VALUES ('abc', 'abcdef', 300, 'zz')")
	mustExec("INSERT IGNORE INTO ig (s) VALUES ('q')")
	mustExec("UPDATE IGNORE ig SET n = 'x9' WHERE id = 2")
	if got := rows("SELECT * FROM ig ORDER BY id"); got != "1,0,<nil>,<nil>,<nil>|2,0,abc,255,|3,0,q,<nil>,<nil>" {
		t.Errorf("IGNORE rows: %s", got)
	}
	if err := exec("UPDATE ig SET u = 300 WHERE id = 1"); err == nil {
		t.Error("strict UPDATE stored an out-of-range value")
	}
}
