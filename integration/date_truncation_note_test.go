package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A date-time with a time written to a DATE column keeps the date, with
// MySQL's Note 1292 naming the row (INSERT, UPDATE, ALTER TABLE MODIFY);
// UPDATE and MODIFY warnings name the row they are about.
func TestDateTruncationNotesAndRows(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE dd (id INT PRIMARY KEY, d DATE, t TINYINT, s VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO dd VALUES (1, '2024-01-02 10:00:00', 1, '1'), (2, '2024-01-02', 2, 'abc')")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != "Note|1292|Incorrect date value: '2024-01-02 10:00:00' for column 'd' at row 1" {
		t.Errorf("INSERT warnings = %q", got)
	}
	mustExec(t, db, ctx, "UPDATE dd SET d = '2024-03-04 01:02:03'")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != "Note|1292|Incorrect date value: '2024-03-04 01:02:03' for column 'd' at row 1;Note|1292|Incorrect date value: '2024-03-04 01:02:03' for column 'd' at row 2" {
		t.Errorf("UPDATE warnings = %q", got)
	}
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "ALTER TABLE dd MODIFY s INT")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != "Warning|1366|Incorrect integer value: 'abc' for column 's' at row 2" {
		t.Errorf("MODIFY warnings = %q", got)
	}
}
