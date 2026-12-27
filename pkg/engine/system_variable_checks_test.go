package engine

import (
	"strings"
	"testing"
)

// TestSystemVariableChecks: an unknown system variable is 1193, read or
// SET, and an integer variable refuses strings, fractions and NULL (1232)
// and clamps numbers to its range with warning 1292, as MySQL 8.4 does.
func TestSystemVariableChecks(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT @@NoSuch":                        "Unknown system variable 'NoSuch'",
		"SELECT @@GLOBAL.nosuch":                 "Unknown system variable 'nosuch'",
		"SET @@nosuchvar = 1":                    "Unknown system variable 'nosuchvar'",
		"SET SESSION NoSuch = 1":                 "Unknown system variable 'NoSuch'",
		"SET GLOBAL nosuch = 1":                  "Unknown system variable 'nosuch'",
		"SET SESSION max_execution_time = 'abc'": "Incorrect argument type to variable 'max_execution_time'",
		"SET SESSION max_execution_time = 5.5":   "Incorrect argument type to variable 'max_execution_time'",
		"SET wait_timeout = NULL":                "Incorrect argument type to variable 'wait_timeout'",
	} {
		_, err := db.Exec(ctx, q)
		if strings.HasPrefix(q, "SELECT") {
			var rows interface{ Close() error }
			rows, err = db.Query(ctx, q)
			if err == nil {
				rows.Close()
			}
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	execAll(t, db, ctx, "SET sort_buffer_size = -1")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "Truncated incorrect sort_buffer_size value: '-1'") {
		t.Errorf("warnings %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT @@sort_buffer_size"); got != "32768" {
		t.Errorf("@@sort_buffer_size = %s, want 32768", got)
	}
	execAll(t, db, ctx, "SET @x = 'a', max_execution_time = 7, @@session.cte_max_recursion_depth = TRUE")
	if got := queryRowsText(t, db, ctx, "SELECT @@max_execution_time, @@cte_max_recursion_depth"); got != "7,1" {
		t.Errorf("got %s", got)
	}
}
