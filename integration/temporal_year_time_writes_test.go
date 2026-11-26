package integration

import (
	"strings"
	"testing"
)

// A temporal expression written to a YEAR column stores its year, as in
// MySQL (CURDATE(), DATE(t), CAST(... AS DATE)); a plain DATE/DATETIME
// column copied there is its number, out of YEAR's range (1264). Both
// failed with 1265. And a number past TIME's range written under IGNORE
// is clipped to 838:59:59 with warning 1264 (it was 00:00:00 and 1292).
func TestTemporalExpressionsIntoYear(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE ys (id INT PRIMARY KEY, d DATE, t DATETIME(3))",
		"INSERT INTO ys VALUES (1, '2024-02-29', '1999-12-31 23:59:59.999')",
		"CREATE TABLE yt (id INT PRIMARY KEY, y YEAR)",
		"INSERT INTO yt VALUES (1, NULL)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ expr, want string }{
		{"DATE(ys.t)", "1999"}, {"CAST('2024-05-06' AS DATE)", "2024"}, {"TIMESTAMP('2021-01-01 10:00:00')", "2021"},
		{"ys.d + INTERVAL 1 DAY", "2024"}, {"MAKEDATE(2023, 5)", "2023"},
	} {
		if _, err := db.Exec(ctx, "UPDATE yt JOIN ys ON ys.id = yt.id SET yt.y = "+c.expr); err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		if got := rowsToStr(t, db, ctx, "SELECT y FROM yt"); got != c.want {
			t.Errorf("YEAR from %s = %s, want %s", c.expr, got, c.want)
		}
	}
	for _, expr := range []string{"ys.d", "ys.t"} {
		_, err := db.Exec(ctx, "UPDATE yt JOIN ys ON ys.id = yt.id SET yt.y = "+expr)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "out of range") {
			t.Errorf("YEAR from the column %s: %v, want out of range", expr, err)
		}
	}
}

func TestLenientTimeClipping(t *testing.T) {
	db, ctx := p2db(t)
	if _, err := db.Exec(ctx, "CREATE TABLE tc (id INT PRIMARY KEY, c TIME)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT IGNORE INTO tc VALUES (1, 3221225470.5e0), (2, -1e10), (3, 99999999), (4, 8385959), (5, -10.5e0), (6, 7999)"); err != nil {
		t.Fatal(err)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT c FROM tc ORDER BY id"), "838:59:59;-838:59:59;838:59:59;838:59:59;-00:00:11;00:00:00"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
