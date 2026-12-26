package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Case-insensitive collations. Every comparison used to be binary whatever
// COLLATE a column or table declared, while information_schema reported
// the declared *_ci collation: WHERE email = 'ALICE@X.ORG' missed
// 'alice@x.org', UNIQUE accepted both, and a MySQL dump (whose tables say
// COLLATE=utf8mb4_0900_ai_ci) lost MySQL's semantics on import. Columns
// with a *_ci collation (column COLLATE, or the table's default for text
// columns) now compare case- and accent-insensitively in WHERE, JOIN,
// LIKE, IN, BETWEEN, GROUP BY, DISTINCT, ORDER BY and UNIQUE; others stay
// binary.
func TestCaseInsensitiveCollations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ci.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, email VARCHAR(100) COLLATE utf8mb4_general_ci UNIQUE, name VARCHAR(50), city VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, KEY kc (city))",
		"INSERT INTO u VALUES (1, 'Alice@X.org', 'Alice', 'Zürich'), (2, 'bob@x.org', 'bob', 'zurich'), (3, 'carol@x.org', 'Carol', 'Bern')",
		"CREATE TABLE o (id INT PRIMARY KEY, email VARCHAR(100), total INT) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
		"INSERT INTO o VALUES (10, 'ALICE@x.org', 5), (11, 'BOB@X.ORG', 7)",
		"CREATE TABLE f (id INT PRIMARY KEY, fruit VARCHAR(20)) COLLATE utf8mb4_unicode_ci",
		"INSERT INTO f VALUES (1, 'banana'), (2, 'Apple'), (3, 'cherry'), (4, 'apple')",
	} {
		mustExec(t, db, ctx, s)
	}
	check := func(db *engine.DB) {
		t.Helper()
		for q, want := range map[string]string{
			"SELECT id FROM u WHERE email = 'alice@x.org'":                                 "1",
			"SELECT id FROM u WHERE email <> 'ALICE@X.ORG' ORDER BY id":                    "2;3",
			"SELECT id FROM u WHERE name = 'alice'":                                        "",
			"SELECT id FROM u WHERE email IN ('BOB@X.ORG', 'nobody') ORDER BY id":          "2",
			"SELECT id FROM u WHERE email LIKE 'ALICE%'":                                   "1",
			"SELECT id FROM u WHERE name LIKE 'alice%'":                                    "",
			"SELECT id FROM u WHERE city = 'ZURICH' ORDER BY id":                           "1;2",
			"SELECT id FROM u WHERE city IN ('zürich') ORDER BY id":                        "1;2",
			"SELECT id FROM u WHERE email BETWEEN 'B' AND 'BZ' ORDER BY id":                "2",
			"SELECT COUNT(*) FROM u WHERE city = 'zurich'":                                 "2",
			"SELECT COUNT(*), COUNT(DISTINCT city) FROM u":                                 "3|2",
			"SELECT COUNT(*) FROM u GROUP BY city ORDER BY COUNT(*)":                       "1;2",
			"SELECT COUNT(*) FROM (SELECT DISTINCT city FROM u) d":                         "2",
			"SELECT name FROM u ORDER BY name":                                             "Alice;Carol;bob",
			"SELECT email FROM u ORDER BY email":                                           "Alice@X.org;bob@x.org;carol@x.org",
			"SELECT u.id, o.id FROM u JOIN o ON u.email = o.email ORDER BY u.id":           "1|10;2|11",
			"SELECT o.id FROM o WHERE email = 'alice@X.ORG'":                               "10",
			"SELECT id FROM u WHERE email = (SELECT email FROM o WHERE id = 11)":           "2",
			"SELECT id FROM u WHERE email COLLATE utf8mb4_bin = 'alice@x.org'":             "",
			"SELECT id FROM u WHERE name COLLATE utf8mb4_general_ci = 'BOB'":               "2",
			"SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_NAME = 'o'": "utf8mb4_general_ci",
			"SELECT fruit FROM f WHERE id < 4 ORDER BY fruit":                              "Apple;banana;cherry",
			"SELECT fruit FROM f WHERE id < 4 ORDER BY fruit DESC":                         "cherry;banana;Apple",
			"SELECT COUNT(*) FROM f WHERE fruit LIKE 'APP%'":                               "2",
			"SELECT COUNT(*) FROM f WHERE fruit LIKE BINARY 'app%'":                        "1",
			"SELECT COUNT(*) FROM f WHERE BINARY fruit = 'apple'":                          "1",
			"SELECT COUNT(*) FROM f WHERE fruit = BINARY 'Apple'":                          "1",
			"SELECT fruit, COUNT(*) FROM f GROUP BY fruit ORDER BY fruit":                  "Apple|2;banana|1;cherry|1",
			"SELECT COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'u' AND COLLATION_NAME IS NOT NULL ORDER BY ORDINAL_POSITION": "email|utf8mb4_general_ci;name|utf8mb4_0900_ai_ci;city|utf8mb4_0900_ai_ci",
		} {
			if got := rowsToStr(t, db, ctx, q); got != want {
				t.Errorf("%s = %q, want %q", q, got, want)
			}
		}
		if _, err := db.Exec(ctx, "INSERT INTO u VALUES (4, 'ALICE@x.ORG', 'x', 'y')"); err == nil || !strings.Contains(err.Error(), "UNIQUE") {
			t.Errorf("case-variant duplicate in a unique ci column: %v", err)
		}
		if _, err := db.Exec(ctx, "INSERT INTO u VALUES (4, 'Dave@x.org', 'Alice', 'y')"); err != nil {
			t.Errorf("binary column takes a case variant: %v", err)
		}
		mustExec(t, db, ctx, "DELETE FROM u WHERE id = 4")
		// MySQL lists an inherited collation that is not its character
		// set's default on the column.
		show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE o")
		if !strings.Contains(show, "COLLATE=utf8mb4_general_ci") || !strings.Contains(show, "`email` varchar(100) COLLATE utf8mb4_general_ci DEFAULT NULL") {
			t.Errorf("SHOW CREATE TABLE o:\n%s", show)
		}
	}
	check(db)

	// Explicit transactions check UNIQUE at statement and COMMIT time.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO u VALUES (5, 'eve@x.org', 'e', 'e')"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO u VALUES (6, 'EVE@X.ORG', 'e', 'e')"); err == nil {
		t.Error("case-variant duplicate inside a transaction was accepted")
	}
	if got := func() string {
		rows, err := tx.Query(ctx, "SELECT id FROM u WHERE email = 'EVE@x.org'")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(id))
		}
		return strings.Join(out, ",")
	}(); got != "5" {
		t.Errorf("pending row by ci lookup: %q", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	check(db)
}

// The table default follows CREATE TABLE LIKE and reaches columns added
// later; DEFAULT CHARSET=x alone means x's default collation (MySQL), and
// a MODIFY to another collation rebuilds the column's indexes.
func TestTableDefaultCollation(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE f (id INT PRIMARY KEY, fruit VARCHAR(20), j JSON) DEFAULT CHARSET=latin1",
		"CREATE TABLE f2 LIKE f",
		"ALTER TABLE f2 ADD COLUMN extra TEXT",
		"INSERT INTO f2 VALUES (1, 'A', '{}', 'X')",
		"CREATE TABLE g (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_bin, KEY ks (s))",
		"INSERT INTO g VALUES (1, 'A'), (2, 'a')",
	} {
		mustExec(t, db, ctx, s)
	}
	for q, want := range map[string]string{
		"SELECT COUNT(*) FROM f2 WHERE fruit = 'a' AND extra = 'x'":                                                                            "1",
		"SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_NAME = 'f2'":                                                        "utf8mb4_general_ci",
		"SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'f2' AND COLUMN_NAME IN ('j', 'extra') ORDER BY COLUMN_NAME": "utf8mb4_general_ci;NULL",
		"SELECT id FROM g WHERE s = 'A'": "1",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE g MODIFY s VARCHAR(10) COLLATE utf8mb4_general_ci")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM g WHERE s = 'A' ORDER BY id"); got != "1;2" {
		t.Errorf("after MODIFY to a ci collation: %q", got)
	}
	if _, err := db.Exec(ctx, "CREATE UNIQUE INDEX gu ON g (s)"); err == nil {
		t.Error("a unique ci index over 'A' and 'a' was created")
	}
	mustExec(t, db, ctx, "ALTER TABLE g MODIFY s VARCHAR(10)")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM g WHERE s = 'A' ORDER BY id"); got != "1" {
		t.Errorf("after MODIFY back to the table default (binary): %q", got)
	}
}

// Options.DefaultCollation (cobaltdb-server -default-collation) gives tables
// created without COLLATE/CHARSET MySQL's case-insensitive comparisons, as
// ORMs that create tables without them expect; it does not touch tables
// that state a collation or charset, and survives reopen with the table.
func TestDefaultCollationOption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dc.db")
	db, err := engine.Open(path, &engine.Options{DefaultCollation: "utf8mb4_0900_ai_ci"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(50) UNIQUE)")
	mustExec(t, db, ctx, "CREATE TABLE codes (id INT PRIMARY KEY, code VARCHAR(10)) COLLATE=utf8mb4_bin")
	mustExec(t, db, ctx, "INSERT INTO users VALUES (1, 'Ann@x.org')")
	mustExec(t, db, ctx, "INSERT INTO codes VALUES (1, 'Ab')")
	if _, err := db.Exec(ctx, "INSERT INTO users VALUES (2, 'ANN@X.ORG')"); err == nil {
		t.Error("case variant accepted by a UNIQUE column under the default ci collation")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for q, want := range map[string]string{
		"SELECT id FROM users WHERE email = 'ann@x.org'": "1",
		"SELECT id FROM codes WHERE code = 'ab'":         "",
		"SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME": "codes|utf8mb4_bin;users|utf8mb4_0900_ai_ci",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}

// A primary key with a case-insensitive column: table keys hold its values
// as given, so 'Bob' and 'bob' were both accepted. A hidden unique index of
// folded keys enforces it (and serves lookups on the key); it is not listed
// anywhere a dump or a client reads indexes.
func TestCaseInsensitivePrimaryKey(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE users (name VARCHAR(20) PRIMARY KEY, n INT) COLLATE=utf8mb4_0900_ai_ci")
	mustExec(t, db, ctx, "INSERT INTO users VALUES ('Bob', 1)")
	for _, dup := range []string{"INSERT INTO users VALUES ('bob', 2)", "INSERT INTO users VALUES ('BÖB', 3)"} {
		if _, err := db.Exec(ctx, dup); err == nil {
			t.Errorf("%s: accepted", dup)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO users VALUES ('alice', 4)")
	if _, err := db.Exec(ctx, "UPDATE users SET name = 'ALICE ' WHERE name = 'bob'"); err != nil {
		t.Fatal(err) // trailing space: a different value (NO PAD)
	}
	if _, err := db.Exec(ctx, "UPDATE users SET name = 'Alice' WHERE n = 1"); err == nil {
		t.Error("UPDATE to a case variant of another key was accepted")
	}
	before := db.StatusVariables()["Select_scan"]
	if got := rowsToStr(t, db, ctx, "SELECT n FROM users WHERE name = 'ALICE'"); got != "4" {
		t.Errorf("lookup: %q", got)
	}
	if n := db.StatusVariables()["Select_scan"] - before; n != 0 {
		t.Errorf("lookup on the key read the table %d times", n)
	}
	for q, want := range map[string]string{
		"SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_NAME = 'users'": "1",
		"SHOW INDEX FROM users": "users|0|PRIMARY|1|name|A|2|NULL|NULL||BTREE|||YES|NULL", // Cardinality: the row estimate
	} {
		if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, want) {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	if show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE users"); strings.Contains(show, "__pk_ci") {
		t.Errorf("hidden index in SHOW CREATE TABLE:\n%s", show)
	}
}
