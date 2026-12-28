package protocol

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Column types MySQL refuses at CREATE TABLE: ENUM/SET members past 255
// characters (3505), a SET of more than 64 members (1097) or with a comma
// (1367), members repeated with ASCII case folded under a _ci collation
// (1291, naming the first; members lose trailing spaces), YEAR(2) (1818) and TEXT(n) past 2^32 - 1
// (1439); without strict mode a VARCHAR too long for its character set
// becomes MEDIUMTEXT or LONGTEXT with note 1246.
func TestColumnTypeLimits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.GetCatalog().SetDefaultCollation("utf8mb4_0900_ai_ci")
	ctx := context.Background()
	members := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf("'v%d'", i)
		}
		return strings.Join(parts, ",")
	}
	cases := []struct {
		q    string
		code uint16
		text string
	}{
		{"CREATE TABLE ctl (a ENUM('" + strings.Repeat("é", 256) + "'))", 3505, "Too long enumeration/set value for column a."},
		{"CREATE TABLE ctl (a SET(" + members(65) + "))", 1097, "Too many strings for column a and SET"},
		{"CREATE TABLE ctl (a SET('a,b'))", 1367, "Illegal set 'a,b' value found during parsing"},
		{"CREATE TABLE ctl (a ENUM('a', 'A'))", 1291, "Column 'a' has duplicated value 'a' in ENUM"},
		{"CREATE TABLE ctl (a ENUM('a', 'a ') COLLATE utf8mb4_bin)", 1291, "duplicated value 'a' in ENUM"},
		{"CREATE TABLE ctl (a YEAR(2))", 1818, "Invalid display width. Use YEAR instead."},
		{"CREATE TABLE ctl (a TEXT(4294967296))", 1439, "Display width out of range for column 'a' (max = 4294967295)"},
	}
	for _, c := range cases {
		_, err := db.Exec(ctx, c.q)
		if err == nil {
			t.Errorf("%.50s: no error", c.q)
			_, _ = db.Exec(ctx, "DROP TABLE ctl")
			continue
		}
		if code, msg := mysqlErrorText(err, ""); code != c.code || !strings.Contains(msg, c.text) {
			t.Errorf("%.50s: %d %q, want %d %q", c.q, code, msg, c.code, c.text)
		}
	}
	for _, q := range []string{
		"CREATE TABLE ctl1 (a ENUM('" + strings.Repeat("é", 255) + "'))",
		"CREATE TABLE ctl2 (a SET(" + members(64) + "))",
		"CREATE TABLE ctl3 (a ENUM('a', 'A') COLLATE utf8mb4_bin, b ENUM('Ä', 'ä'), d ENUM('é', 'e'))",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%.50s: %v", q, err)
		}
	}
	// Without strict mode.
	defer catalog.BindLenientWrites(false)()
	if _, err := db.Exec(ctx, "CREATE TABLE ctl4 (a VARCHAR(16384), b VARCHAR(5000000), c VARBINARY(70000), d VARCHAR(30000) CHARACTER SET latin1)"); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a": "mediumtext", "b": "longtext", "c": "mediumblob", "d": "varchar(30000)"}
	tbl, err := db.GetCatalog().GetTable("ctl4")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range tbl.Columns {
		if got := strings.ToLower(c.SQLType); got != want[c.Name] {
			t.Errorf("%s: %s, want %s", c.Name, got, want[c.Name])
		}
	}
	if _, err := db.Exec(ctx, "CREATE TABLE ctl5 (a VARCHAR(20000) NOT NULL DEFAULT 'x')"); err == nil {
		t.Error("a VARCHAR with a DEFAULT was converted")
	}
}
