package integration

import "testing"

// A DECIMAL value written to a text column keeps its scale, as MySQL 8.4
// writes it: a DECIMAL(8,3) 1.5 stores '1.500' and the literal 1.50
// '1.50' (they stored '1.5'), and a quotient or AVG its internal fraction
// in nine-digit words ('1.666666666', '-0.375000000'). INET_ATON reads a
// DECIMAL argument's text (INET_ATON(1.0000) is 1.0.0.0).
func TestDecimalValuesIntoTextColumns(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE wd1 (d DECIMAL(8,3), i INT)",
		"INSERT INTO wd1 VALUES (1.5, 5), (-2.25, 7)",
		"CREATE TABLE wd2 (id INT PRIMARY KEY AUTO_INCREMENT, c VARCHAR(20))",
		"INSERT INTO wd2 (c) SELECT d FROM wd1",
		"INSERT INTO wd2 (c) SELECT i / 3 FROM wd1",
		"INSERT INTO wd2 (c) SELECT AVG(d) FROM wd1",
		"INSERT INTO wd2 (c) VALUES (1.50), (10 / 4)",
	} {
		mustExec(t, db, ctx, s)
	}
	want := "1.500;-2.250;1.666666666;2.333333333;-0.375000000;1.50;2.500000000"
	if got := rowsToStr(t, db, ctx, "SELECT c FROM wd2 ORDER BY id"); got != want {
		t.Errorf("stored = %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "UPDATE wd2, wd1 SET wd2.c = wd1.d WHERE wd1.i = 5 AND wd2.id = 1")
	mustExec(t, db, ctx, "UPDATE wd2 SET c = 2.50 WHERE id = 2")
	if got := rowsToStr(t, db, ctx, "SELECT c FROM wd2 WHERE id IN (1, 2) ORDER BY id"); got != "1.500;2.50" {
		t.Errorf("updated = %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT INET_ATON(1.0000), INET_ATON(10.0000)"); got != "16777216|167772160" {
		t.Errorf("INET_ATON = %q", got)
	}
}
