package integration

import "testing"

// Values written across temporal types follow MySQL: a DATE-typed value
// into a TIME column is 00:00:00, a TIME-typed one into a DATE/DATETIME
// column is that time on today's date, and INSERT ... SELECT converts
// them as UPDATE does (YEAR targets too). A DECIMAL select value is a
// number there, not text: i / 3 past TIME's range is clipped to
// 838:59:59 under IGNORE (as text it was 00:00:00).
func TestTemporalCrossTypeWrites(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE tx1 (id INT PRIMARY KEY, d DATE, tm TIME, i INT)",
		"INSERT INTO tx1 VALUES (1, '2024-02-29', '10:30:00', 2147483647)",
		"CREATE TABLE tx2 (id INT AUTO_INCREMENT PRIMARY KEY, t TIME, d DATE, dt DATETIME, y YEAR)",
		"INSERT INTO tx2 (t, d, dt, y) SELECT d, tm, tm, d + INTERVAL 1 DAY FROM tx1",
		"INSERT IGNORE INTO tx2 (t) SELECT i / 3 FROM tx1",
		"UPDATE tx1 SET tm = d",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT t, d = CURDATE(), DATE(dt) = CURDATE(), TIME(dt), y FROM tx2 WHERE id = 1"),
		"00:00:00|true|true|10:30:00|2024"; got != want {
		t.Errorf("INSERT ... SELECT: got %q, want %q", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT t FROM tx2 WHERE id = 2"); got != "838:59:59" {
		t.Errorf("i / 3 into TIME under IGNORE = %s, want 838:59:59", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT tm FROM tx1"); got != "00:00:00" {
		t.Errorf("UPDATE SET time = date = %s, want 00:00:00", got)
	}
}
