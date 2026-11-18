package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestStrictNumberTextErrors pins MySQL's strict-mode error for text an
// INTEGER or DOUBLE column cannot read: a number followed by other text
// in an integer column and any unreadable text in a DOUBLE column are
// 1265 "Data truncated for column" (they were 1366 "Incorrect ... value"),
// while text without a number in an integer column and any bad DECIMAL
// stay 1366.
func TestStrictNumberTextErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ns (i INT, d DECIMAL(5,2), f DOUBLE)")
	for sql, want := range map[string]string{
		"INSERT INTO ns (i) VALUES ('12abc')":   "Data truncated for column 'i'",
		"INSERT INTO ns (i) VALUES ('1.5.5')":   "Data truncated for column 'i'",
		"INSERT INTO ns (i) VALUES (1), ('2x')": "Data truncated for column 'i'",
		"INSERT INTO ns (f) VALUES ('q')":       "Data truncated for column 'f'",
		"INSERT INTO ns (f) VALUES ('2.5q')":    "Data truncated for column 'f'",
		"INSERT INTO ns (i) VALUES ('abc')":     "invalid integer value",
		"INSERT INTO ns (d) VALUES ('1.5x')":    "invalid decimal value",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", sql, err, want)
		}
	}
}
