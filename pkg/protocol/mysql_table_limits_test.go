package protocol

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL's limits on a table's definition: 1017 columns (hidden columns of
// functional key parts included), 64 keys (PRIMARY included), 16 key
// parts, and comment lengths in characters; a failed statement leaves the
// table as it was.
func TestTableDefinitionLimits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	list := func(n int, f string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(f, i)
		}
		return strings.Join(parts, ", ")
	}
	exec := func(q string) error { _, err := db.Exec(ctx, q); return err }
	cases := []struct {
		setup, q string
		code     uint16
		text     string
	}{
		{"", "CREATE TABLE tl (" + list(1018, "c%d TINYINT") + ")", 1117, "Too many columns"},
		{"CREATE TABLE tl (" + list(1017, "c%d TINYINT") + ")", "ALTER TABLE tl ADD COLUMN cx INT", 1117, "Too many columns"},
		{"", "CREATE TABLE tl (" + list(1016, "c%d TINYINT") + ", KEY ((c0 + 1)), KEY ((c1 + 1)))", 1117, "Too many columns"},
		{"", "CREATE TABLE tl (id INT PRIMARY KEY, a INT, " + list(64, "KEY k%d (a)") + ")", 1069, "Too many keys specified; max 64 keys allowed"},
		{"CREATE TABLE tl (a INT, " + list(64, "KEY k%d (a)") + ")", "CREATE INDEX kx ON tl (a)", 1069, "Too many keys"},
		{"CREATE TABLE tl (a INT, " + list(64, "KEY k%d (a)") + ")", "ALTER TABLE tl ADD KEY kx (a)", 1069, "Too many keys"},
		{"", "CREATE TABLE tl (" + list(17, "c%d INT") + ", KEY k (" + list(17, "c%d") + "))", 1070, "Too many key parts specified; max 16 parts allowed"},
		{"", "CREATE TABLE tl (a INT) COMMENT '" + strings.Repeat("x", 2049) + "'", 1628, "Comment for table 'tl' is too long (max = 2048)"},
		{"", "CREATE TABLE tl (a INT COMMENT '" + strings.Repeat("x", 1025) + "')", 1629, "Comment for field 'a' is too long (max = 1024)"},
		{"CREATE TABLE tl (a INT)", "ALTER TABLE tl MODIFY a INT COMMENT '" + strings.Repeat("x", 1025) + "'", 1629, "Comment for field 'a'"},
		{"CREATE TABLE tl (a INT)", "CREATE INDEX k ON tl (a) COMMENT '" + strings.Repeat("x", 1025) + "'", 1688, "Comment for index 'k' is too long (max = 1024)"},
	}
	for _, c := range cases {
		_ = exec("DROP TABLE IF EXISTS tl")
		if c.setup != "" {
			if err := exec(c.setup); err != nil {
				t.Fatalf("%.40s: %v", c.setup, err)
			}
		}
		err := exec(c.q)
		if err == nil {
			t.Errorf("%.50s: no error", c.q)
			continue
		}
		if code, msg := mysqlErrorText(err, ""); code != c.code || !strings.Contains(msg, c.text) {
			t.Errorf("%.50s: %d %q, want %d %q", c.q, code, msg, c.code, c.text)
		}
	}
	// A refused CREATE TABLE leaves no table, a refused ALTER the old one.
	_ = exec("DROP TABLE IF EXISTS tl")
	if err := exec("CREATE TABLE tl (a INT) COMMENT '" + strings.Repeat("x", 2049) + "'"); err == nil {
		t.Fatal("no error")
	}
	if err := exec("CREATE TABLE tl (a INT)"); err != nil {
		t.Fatalf("table left behind: %v", err)
	}
	if err := exec("ALTER TABLE tl ADD COLUMN b INT, COMMENT '" + strings.Repeat("x", 2049) + "'"); err == nil {
		t.Fatal("no error")
	}
	if err := exec("INSERT INTO tl VALUES (1)"); err != nil {
		t.Errorf("ALTER not undone: %v", err)
	}
	// At the limits.
	for _, q := range []string{
		"DROP TABLE tl",
		"CREATE TABLE tl (" + list(1016, "c%d TINYINT") + ", KEY ((c0 + 1)))",
		"DROP TABLE tl",
		"CREATE TABLE tl (a INT, b INT, " + list(63, "KEY k%d (a)") + ", UNIQUE (b))",
		"DROP TABLE tl",
		"CREATE TABLE tl (" + list(16, "c%d INT") + ", KEY k (" + list(16, "c%d") + ")) COMMENT '" + strings.Repeat("é", 2048) + "'",
	} {
		if err := exec(q); err != nil {
			t.Errorf("%.50s: %v", q, err)
		}
	}
}
