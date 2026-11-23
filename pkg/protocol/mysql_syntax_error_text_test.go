package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Syntax errors go out in MySQL 8.4's wording, near the text where the
// parser failed and with its line; a stray comma was read as a column
// named "," (`SELECT a,, b` ran).
func TestMySQLSyntaxErrorText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE er (id INT PRIMARY KEY, a INT, b INT)"); err != nil {
		t.Fatal(err)
	}
	const prefix = "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near "
	for q, near := range map[string]string{
		"SELEC 1":                                   "'SELEC 1' at line 1",
		"SELECT * FROM er LIMIT -1":                 "'-1' at line 1",
		"SELECT * FROM er LIMIT 'a'":                "''a'' at line 1",
		"SELECT * FROM":                             "'' at line 1",
		"SELECT a,, b FROM er":                      "', b FROM er' at line 1",
		"SELECT ,a FROM er":                         "',a FROM er' at line 1",
		"UPDATE er SET WHERE id = 1":                "'WHERE id = 1' at line 1",
		"SELECT LEFT('abc')":                        "')' at line 1",
		"SELECT * FROM er WHERE id IN ()":           "')' at line 1",
		"SELECT * FROM er\nWHERE id = 1\nAND AND 2": "'AND 2' at line 3",
		"SELECT 'unterminated":                      "''unterminated' at line 1",
	} {
		_, err := db.Query(ctx, q)
		if err == nil {
			t.Errorf("%q: no error", q)
			continue
		}
		if code, msg := mysqlErrorText(err, "db"); code != 1064 || msg != prefix+near {
			t.Errorf("%q: %d %q, want near %s", q, code, msg, near)
		}
	}
}
