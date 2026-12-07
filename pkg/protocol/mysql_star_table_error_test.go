package protocol

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A qualified star naming no source is 1051 "Unknown table 'y'" with no
// schema in MySQL 8.4 and 8.0 (#74), while DROP TABLE's 1051 names the
// schema ('db.nope'): the star error keeps its text, the bare engine text
// still gets the schema.
func TestUnknownStarTableErrorText(t *testing.T) {
	for _, tc := range []struct {
		err      error
		db, want string
	}{
		{&catalog.UnknownStarTableError{Table: "y"}, "p", "Unknown table 'y'"},
		{fmt.Errorf("wrapped: %w", &catalog.UnknownStarTableError{Table: "dw"}), "", "Unknown table 'dw'"},
		{fmt.Errorf("Unknown table 'nope'"), "p", "Unknown table 'p.nope'"},
		{fmt.Errorf("Unknown table 'nope'"), "", "Unknown table '" + catalog.DefaultSchemaName + ".nope'"},
	} {
		code, msg := mysqlErrorText(tc.err, tc.db)
		if code != 1051 || msg != tc.want || mysqlSQLStates[code] != "42S02" {
			t.Errorf("%v (db %q) = %d %q, want 1051 %q (42S02)", tc.err, tc.db, code, msg, tc.want)
		}
	}
}
