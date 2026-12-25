package engine

import (
	"context"
	"strings"
	"testing"
)

// TestAlterCopyRefusesStoredZeroDates: an ALTER TABLE MySQL 8.4 runs by
// copying the table (a column type change) stores every value again, so
// a strict session's NO_ZERO_DATE refuses a zero date another column
// holds (1292, by row and column), while an in-place change (NOT NULL, a
// wider VARCHAR) does not; without strict mode the value is kept with
// warning 1264 and, under NO_ZERO_IN_DATE, a zero month or day becomes
// the zero date. A failed ALTER leaves the dates as they were.
func TestAlterCopyRefusesStoredZeroDates(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx,
		"SET sql_mode = ''",
		"CREATE TABLE zc (id INT PRIMARY KEY, a INT, v VARCHAR(5), d DATETIME, e DATE)",
		"INSERT INTO zc VALUES (1, 1, 'x', '0000-00-00', '2024-00-05'), (2, 1, 'x', '2024-01-01', '2024-00-05')",
		"SET sql_mode = DEFAULT",
		"ALTER TABLE zc MODIFY a INT NOT NULL",
		"ALTER TABLE zc MODIFY v VARCHAR(10)")
	for _, q := range []string{"ALTER TABLE zc MODIFY a BIGINT", "ALTER TABLE zc MODIFY v VARCHAR(3)"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "Incorrect datetime value: '0000-00-00 00:00:00' for column 'd' at row 1") {
			t.Errorf("%s: %v, want 1292 for d", q, err)
		}
	}
	execAll(t, db, ctx, "SET sql_mode = 'NO_ZERO_IN_DATE'")
	if _, err := db.Exec(ctx, "ALTER TABLE zc MODIFY a BIGINT, ADD UNIQUE (v)"); err == nil {
		t.Fatal("duplicate v: altered")
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT e FROM zc ORDER BY id"), "2024-00-05 2024-00-05"; got != want {
		t.Errorf("after the failed ALTER %q, want %q", got, want)
	}
	execAll(t, db, ctx, "ALTER TABLE zc MODIFY a BIGINT")
	if got, want := queryRowsText(t, db, ctx, "SELECT e FROM zc ORDER BY id"), "0000-00-00 0000-00-00"; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
}
