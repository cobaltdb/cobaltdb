package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSessionSetVariables pins MySQL 8.4's SET behavior: sql_mode is
// stored expanded and in MySQL's order (TRADITIONAL and ANSI set their
// modes, a leading comma is dropped) and an unknown mode is 1231; a word
// assigned to an @@ variable is its text (SET @@autocommit = OFF was an
// unknown column); other session variables read back what was set;
// SET GLOBAL leaves the session alone; max_allowed_packet is read-only
// for a session (1621).
func TestSessionSetVariables(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, c := range []struct{ set, q, want string }{
		{"SET @@session.sql_mode = 'TRADITIONAL'", "SELECT @@sql_mode", "STRICT_TRANS_TABLES,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,TRADITIONAL,NO_ENGINE_SUBSTITUTION"},
		{"SET sql_mode = 'ANSI'", "SELECT @@sql_mode", "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI"},
		{"SET sql_mode = ''", "SELECT @@sql_mode", ""},
		{"SET SESSION sql_mode = CONCAT(@@sql_mode, ',STRICT_ALL_TABLES')", "SELECT @@sql_mode", "STRICT_ALL_TABLES"},
		{"SET sql_mode = 'NO_ZERO_DATE,NO_ZERO_IN_DATE'", "SELECT @@sql_mode", "NO_ZERO_IN_DATE,NO_ZERO_DATE"},
		{"SET @@autocommit = OFF", "SELECT @@autocommit", "0"},
		{"SET autocommit = ON", "SELECT @@autocommit", "1"},
		{"SET SESSION wait_timeout = 600, net_read_timeout = 60", "SELECT @@wait_timeout, @@net_read_timeout", "600|60"},
		{"SET unique_checks = 0", "SELECT @@unique_checks", "0"},
		{"SET unique_checks = DEFAULT", "SELECT @@unique_checks", "1"},
		{"SET GLOBAL wait_timeout = 100", "SELECT @@session.wait_timeout", "600"},
	} {
		mustExec(t, db, ctx, c.set)
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s; %s = %s, want %s", c.set, c.q, got, c.want)
		}
	}
	for q, want := range map[string]string{
		"SET sql_mode = 'bogus_mode'":   "Variable 'sql_mode' can't be set to the value of 'bogus_mode'",
		"SET @@max_allowed_packet = 10": "SESSION variable 'max_allowed_packet' is read-only. Use SET GLOBAL to assign the value",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
}
