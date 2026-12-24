package engine

import "testing"

// + - * over a DATETIME(n)/TIME(n) value stored in a string column keep
// MySQL's six fraction digits when the value has microseconds, none
// without them, in UPDATE and INSERT ... SELECT alike.
func TestTemporalArithmeticStoredText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE ts (id INT PRIMARY KEY, t DATETIME(3), t2 DATETIME(3), tm TIME(2), dt DATE)",
		"INSERT INTO ts VALUES (1, '2024-02-29 12:30:00.123', '2024-02-29 12:30:00.000', '10:00:00.5', '2024-01-01')",
		"CREATE TABLE tt (id INT PRIMARY KEY AUTO_INCREMENT, c TEXT)",
		"INSERT INTO tt (c) SELECT t + 0 FROM ts",
		"INSERT INTO tt (c) SELECT tm + 0 FROM ts",
		"INSERT INTO tt (c) SELECT t2 + 0.5 FROM ts",
		"INSERT INTO tt (c) SELECT dt + 0 FROM ts",
		"INSERT INTO tt (c) VALUES ('')",
		"UPDATE tt, ts SET tt.c = ts.t * 1.5 WHERE tt.id = 5",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT c FROM tt ORDER BY id"), "20240229123000.123000 100000.500000 20240229123000.5 20240101 30360343684500.1845000"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A JSON extraction written to a BIT column is its JSON text's bytes.
func TestJSONExtractionIntoBitColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE jb (id INT PRIMARY KEY, b BIT(16))",
		"INSERT INTO jb VALUES (1, JSON_EXTRACT('[7]', '$[0]'))",
		"INSERT INTO jb SELECT 2, JSON_EXTRACT('[22]', '$[0]')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE jb SET b = JSON_EXTRACT('[123]', '$[0]')"); err == nil {
		t.Error("three bytes into BIT(16): want 1406")
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT b + 0 FROM jb ORDER BY id"), "55 12850"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
