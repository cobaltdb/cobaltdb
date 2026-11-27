package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestZeroDatesFollowSQLMode pins MySQL 8.4's zero date rules in sessions:
// its default sql_mode has NO_ZERO_DATE and NO_ZERO_IN_DATE, so strict
// writes of a zero date or of a date with a zero month or day fail with
// 1292, as do such DEFAULTs (1067) and an ADD COLUMN NOT NULL date over
// rows; IGNORE stores the zero date with 1264. Without the flags such
// dates are kept, strict or not. Only values a statement writes are
// checked: zero dates already stored, and defaults, still work.
func TestZeroDatesFollowSQLMode(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	if got, want := rowsToStr(t, db, ctx, "SELECT @@sql_mode"), "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"; got != want {
		t.Errorf("@@sql_mode = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE zd (id INT PRIMARY KEY, d DATE, dt DATETIME, ts TIMESTAMP NULL)")
	fails := []struct{ q, want string }{
		{"INSERT INTO zd VALUES (1, '0000-00-00', NULL, NULL)", "column 'd': incorrect date value: '0000-00-00'"},
		{"INSERT INTO zd VALUES (2, NULL, 0, NULL)", "column 'dt': incorrect datetime value: '0'"},
		{"INSERT INTO zd VALUES (3, NULL, NULL, '0000-00-00 00:00:00')", "column 'ts': incorrect datetime value: '0000-00-00 00:00:00'"},
		{"INSERT INTO zd VALUES (4, '2024-00-10', NULL, NULL)", "column 'd': incorrect date value: '2024-00-10'"},
		{"CREATE TABLE z1 (id INT PRIMARY KEY, d DATE DEFAULT '0000-00-00')", "Invalid default value for 'd'"},
		{"CREATE TABLE z1 (id INT PRIMARY KEY, d DATE DEFAULT '2024-00-01')", "Invalid default value for 'd'"},
	}
	for _, c := range fails {
		if _, err := db.Exec(ctx, c.q); err == nil || !containsFold(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %s", c.q, err, c.want)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO zd VALUES (5, '2024-01-01', '2024-01-01 10:00:00', NULL)")
	if _, err := db.Exec(ctx, "ALTER TABLE zd ADD COLUMN n DATE NOT NULL"); err == nil || !containsFold(err.Error(), "incorrect date value: '0000-00-00'") {
		t.Errorf("ADD COLUMN n DATE NOT NULL over rows: got %v", err)
	}
	mustExec(t, db, ctx, "INSERT IGNORE INTO zd VALUES (6, '0000-00-00', 0, NULL)")
	if got, want := rowsToStr(t, db, ctx, "SHOW WARNINGS"), "Warning|1264|Out of range value for column 'd' at row 1;Warning|1264|Out of range value for column 'dt' at row 1"; got != want {
		t.Errorf("INSERT IGNORE warnings = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "SET sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_IN_DATE'")
	mustExec(t, db, ctx, "INSERT INTO zd (id, d) VALUES (7, '0000-00-00')")
	mustExec(t, db, ctx, "INSERT INTO zd (id, d) VALUES (8, '0000-05-01')")
	if _, err := db.Exec(ctx, "INSERT INTO zd (id, d) VALUES (9, '2024-05-00')"); err == nil {
		t.Error("'2024-05-00' under NO_ZERO_IN_DATE was stored")
	}
	mustExec(t, db, ctx, "SET sql_mode = 'STRICT_TRANS_TABLES'")
	mustExec(t, db, ctx, "INSERT INTO zd (id, d) VALUES (10, '2024-00-05')")
	if _, err := db.Exec(ctx, "INSERT INTO zd (id, ts) VALUES (11, '2024-00-05')"); err == nil {
		t.Error("a TIMESTAMP took a zero month")
	}
	// A table holding zero dates written without the flags.
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "CREATE TABLE z5 (id INT PRIMARY KEY, d DATE NOT NULL DEFAULT '0000-00-00', n INT)")
	mustExec(t, db, ctx, "INSERT INTO z5 VALUES (1, '0000-00-00', 1)")
	mustExec(t, db, ctx, "SET sql_mode = DEFAULT")
	mustExec(t, db, ctx, "UPDATE z5 SET n = n + 10")
	mustExec(t, db, ctx, "INSERT INTO z5 (id, n) VALUES (3, 3)")
	mustExec(t, db, ctx, "INSERT INTO z5 (id, d, n) VALUES (1, '2024-02-02', 4) ON DUPLICATE KEY UPDATE n = 99")
	if _, err := db.Exec(ctx, "UPDATE z5 SET d = 0 WHERE id = 3"); err == nil {
		t.Error("UPDATE SET d = 0 stored a zero date")
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT * FROM z5 ORDER BY id"), "1|0000-00-00|99;3|0000-00-00|3"; got != want {
		t.Errorf("z5 = %s, want %s", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, d FROM zd ORDER BY id"), "5|2024-01-01;6|0000-00-00;7|0000-00-00;8|0000-05-01;10|2024-00-05"; got != want {
		t.Errorf("zd = %s, want %s", got, want)
	}
}

// TestServerSQLMode pins engine.SetServerSQLMode: sessions start with the
// server's sql_mode and SET sql_mode = DEFAULT restores it.
func TestServerSQLMode(t *testing.T) {
	if err := engine.SetServerSQLMode("BOGUS"); err == nil {
		t.Error("SetServerSQLMode accepted an unknown mode")
	}
	if err := engine.SetServerSQLMode("strict_trans_tables,no_engine_substitution"); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = engine.SetServerSQLMode("DEFAULT") }()
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE z (id INT PRIMARY KEY, d DATE DEFAULT '0000-00-00')")
	mustExec(t, db, ctx, "INSERT INTO z VALUES (1, '0000-00-00')")
	mustExec(t, db, ctx, "SET sql_mode = 'TRADITIONAL'")
	if _, err := db.Exec(ctx, "INSERT INTO z VALUES (2, '0000-00-00')"); err == nil {
		t.Error("TRADITIONAL stored a zero date")
	}
	mustExec(t, db, ctx, "SET sql_mode = DEFAULT")
	if got, want := rowsToStr(t, db, ctx, "SELECT @@sql_mode, @@GLOBAL.sql_mode"), "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION|STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION"; got != want {
		t.Errorf("modes = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "INSERT INTO z VALUES (3, 0)")
}

func containsFold(s, sub string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
}
