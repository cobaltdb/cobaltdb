package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTimeColumnsStoreAndCompareTimes pins MySQL's TIME columns: values
// are stored as [-]HH:MM:SS[.frac] ('4:3:2' is 04:03:02, 93000 09:30:00),
// values that are no time or past 838:59:59 are refused (1292) in strict
// mode and clipped otherwise, and comparisons with strings or numbers
// (=, ranges, IN, BETWEEN, index lookups) compare times. TIME columns used
// to keep the text as written and compare it as text.
func TestTimeColumnsStoreAndCompareTimes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE tc (id INT PRIMARY KEY, g TIME, h TIME(2), KEY ig (g))")
	mustExec(t, db, ctx, "INSERT INTO tc VALUES (1, '4:3:2', '1:2:3.456'), (2, '10:00', '10'), (3, '9:00:00', '-1:00'), (4, 93000, 123), (5, '1 2:3:4', '838:59:59')")
	for _, sql := range []string{
		"INSERT INTO tc (id, g) VALUES (9, '25:61:00')",
		"INSERT INTO tc (id, g) VALUES (10, 'abc')",
		"INSERT INTO tc (id, g) VALUES (11, '839:00:00')",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "incorrect time value") {
			t.Errorf("%s: err = %v, want incorrect time value", sql, err)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"stored form", "SELECT id, g, h FROM tc ORDER BY g", "1|04:03:02|01:02:03.46;3|09:00:00|-01:00:00.00;4|09:30:00|00:01:23.00;2|10:00:00|00:00:10.00;5|26:03:04|838:59:59.00"},
		{"indexed equality", "SELECT id FROM tc WHERE g = '4:3:2'", "1"},
		{"number equality", "SELECT id FROM tc WHERE g = 40302", "1"},
		{"in list", "SELECT id FROM tc WHERE g IN ('9:00', '10:0:0') ORDER BY id", "2;3"},
		{"range", "SELECT id FROM tc WHERE g > '9:30' ORDER BY id", "2;5"},
		{"between", "SELECT id FROM tc WHERE g BETWEEN '8:00' AND '9:30' ORDER BY id", "3;4"},
		{"fraction", "SELECT id FROM tc WHERE h = '1:2:3.46'", "1"},
	})
	mustExec(t, db, ctx, "SET SESSION sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO tc (id, g) VALUES (12, '839:00:00'), (13, 'abc'), (14, '-900:00:00')")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"lenient", "SELECT id, g FROM tc WHERE id > 11 ORDER BY id", "12|838:59:59;13|00:00:00;14|-838:59:59"},
	})

	// DATE columns keep reading numbers in IN lists as dates when the list
	// also holds strings.
	mustExec(t, db, ctx, "CREATE TABLE dd (id INT PRIMARY KEY, d DATE)")
	mustExec(t, db, ctx, "INSERT INTO dd VALUES (1, '2024-01-31'), (2, '2024-02-01')")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"date mixed in list", "SELECT id FROM dd WHERE d IN (20240131, '2024-02-01') ORDER BY id", "1;2"},
	})
}
