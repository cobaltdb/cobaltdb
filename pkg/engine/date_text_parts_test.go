package engine

import "testing"

// Date texts in str_to_datetime's internal format and with one- or
// three-digit years read as MySQL 8.4 reads them.
func TestDateTextInternalFormatAndShortYears(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, want string }{
		{"SELECT DATE('1-2-3'), DATE('1.2.3'), CAST('123.1.1' AS DATETIME), DATE('123/1/1')", "0001-02-03,2001-02-03,2012-03-01 01:00:00,0123-01-01"},
		{"SELECT YEAR('1.0000'), DATE_FORMAT('1-0-0', '%Y|%m|%d'), DATE('1.0000'), DATE('1.0')", "2001,0001|00|00,<nil>,<nil>"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	if _, err := db.Exec(ctx, "CREATE TABLE dtx (d DATE)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO dtx VALUES ('1-2-3'), ('1.2.3')"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO dtx VALUES ('1.0000')"); err == nil {
		t.Error("INSERT '1.0000': want 1292")
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT d FROM dtx ORDER BY d"), "0001-02-03 2001-02-03"; got != want {
		t.Errorf("stored: got %q, want %q", got, want)
	}
}
