package protocol

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Names a statement defines are checked as MySQL's parser checks them:
// 1059 past 64 characters, 3061 for a user variable SET names so, 1280
// for an index name ending with a space and 1103 for a dropped table's.
func TestIdentifierNameLimits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE inl (a INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("n", 65)
	cases := []struct {
		q    string
		code uint16
		text string
	}{
		{"CREATE TABLE inl (" + long + " INT)", 1059, "Identifier name '" + long + "' is too long"},
		{"CREATE TABLE inl2 (a INT, CONSTRAINT " + long + " CHECK (a > 0))", 1059, "is too long"},
		{"CREATE TABLE inl2 (a INT, CONSTRAINT " + long + " FOREIGN KEY (a) REFERENCES inl (a))", 1059, "is too long"},
		{"CREATE VIEW " + long + " AS SELECT 1", 1059, "is too long"},
		{"CREATE PROCEDURE " + long + "() SELECT 1", 1059, "is too long"},
		{"CREATE FUNCTION " + long + "() RETURNS INT DETERMINISTIC RETURN 1", 1059, "is too long"},
		{"CREATE TRIGGER " + long + " BEFORE INSERT ON inl FOR EACH ROW SET @x = 1", 1059, "is too long"},
		{"WITH " + long + " AS (SELECT 1) SELECT * FROM " + long, 1059, "is too long"},
		{"SET @" + long + " = 1", 3061, "User variable name '" + long + "' is illegal"},
		{"CREATE TABLE inl2 (a INT, KEY `k ` (a))", 1280, "Incorrect index name 'k '"},
		{"CREATE INDEX `k ` ON inl (a)", 1280, "Incorrect index name 'k '"},
		{"DROP TABLE `inl `", 1103, "Incorrect table name 'inl '"},
		{"DROP TABLE IF EXISTS " + long, 1059, "is too long"},
		{"ALTER TABLE inl ADD INDEX " + long + " (a)", 1059, "is too long"},
		{"ALTER TABLE inl ADD CONSTRAINT " + long + " CHECK (a > 0)", 1059, "is too long"},
		{"ALTER TABLE inl ADD INDEX `k ` (a)", 1280, "Incorrect index name 'k '"},
		{"ALTER TABLE inl RENAME COLUMN a TO " + long, 1166, "Incorrect column name '" + long + "'"},
		{"CREATE INDEX " + long + " ON inl (a)", 1059, "is too long"},
		{"CREATE TABLE inl2 (a INT, KEY " + long + " (a))", 1059, "is too long"},
		{"CREATE VIEW `v ` AS SELECT 1", 1103, "Incorrect table name 'v '"},
		{"CREATE PROCEDURE `p `() SELECT 1", 1458, "Incorrect routine name 'p '"},
	}
	for _, c := range cases {
		_, err := db.Exec(ctx, c.q)
		if err == nil {
			t.Errorf("%.50s: no error", c.q)
			continue
		}
		if code, msg := mysqlErrorText(err, ""); code != c.code || msg != c.text && !strings.HasSuffix(msg, c.text) {
			t.Errorf("%.50s: %d %q, want %d %q", c.q, code, msg, c.code, c.text)
		}
	}
	at := strings.Repeat("n", 64)
	for _, q := range []string{
		"CREATE TABLE inl3 (" + at + " INT, CONSTRAINT " + at + " CHECK (" + at + " > 0))",
		"CREATE VIEW " + at + " AS SELECT 1",
		"SET @" + at + " = 1",
		"SELECT 1 AS " + strings.Repeat("a", 256),
		"SELECT * FROM (SELECT 1 AS x) AS " + long,
	} {
		if strings.HasPrefix(q, "SELECT") {
			rows, err := db.Query(ctx, q)
			if err != nil {
				t.Errorf("%.50s: %v", q, err)
				continue
			}
			rows.Close()
		} else if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%.50s: %v", q, err)
		}
	}
}
