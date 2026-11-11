package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTemporalLooseStringComparisons pins MySQL's conversion of a string
// compared with a DATE or DATETIME column to the column's type: dates
// written without zero padding, with other delimiters or compactly
// ('2001-2-5', '2001/03/10', '20010310010101', '01-04-14') matched no row
// (they were compared as text), with and without an index on the column.
// A date-time with a time zone offset is stored in a DATE column as in
// MySQL (it was refused with 1292). Expected rows are MySQL 8.4's.
func TestTemporalLooseStringComparisons(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		db, err := engine.Open(":memory:", nil)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE t (f1 DATE, f2 DATETIME)")
		if indexed {
			mustExec(t, db, ctx, "CREATE INDEX i1 ON t (f1)")
			mustExec(t, db, ctx, "CREATE INDEX i2 ON t (f2)")
		}
		mustExec(t, db, ctx, "INSERT INTO t VALUES ('2001-02-05', '2001-02-05 00:00:00'), "+
			"('2001-03-10', '2001-03-10 01:01:01'), ('2001-04-15', '2001-04-15 00:00:00')")
		runCases(t, db, ctx, []struct{ name, sql, want string }{
			{"range", "SELECT f1 FROM t WHERE f1 >= '2001-2-5 0:0:0' AND f2 <= '2001-4-15' ORDER BY f1", "2001-02-05;2001-03-10;2001-04-15"},
			{"between", "SELECT f2 FROM t WHERE f2 BETWEEN '2001-2-5' AND '01-04-14' ORDER BY f2", "2001-02-05 00:00:00;2001-03-10 01:01:01"},
			{"compact", "SELECT f2 FROM t WHERE f2 = '20010310010101'", "2001-03-10 01:01:01"},
			{"unpadded", "SELECT f1 FROM t WHERE f1 = '2001-2-5'", "2001-02-05"},
			{"in", "SELECT f1 FROM t WHERE f1 IN ('2001-2-5', '2001/03/10') ORDER BY f1", "2001-02-05;2001-03-10"},
			{"date vs time of day", "SELECT COUNT(*) FROM t WHERE f1 = '2001-2-5 10:00'", "0"},
		})
		mustExec(t, db, ctx, "CREATE TABLE d (d DATE)")
		mustExec(t, db, ctx, "INSERT INTO d VALUES ('2021-10-10 23:00:00.123456+01:00')")
		runCases(t, db, ctx, []struct{ name, sql, want string }{
			{"offset into date", "SELECT d FROM d", "2021-10-10"},
		})
		_ = db.Close()
	}
}

// TestTemporalCastToNumber pins MySQL's CAST of DATE, DATETIME and TIME
// values to numbers: their number (20060810), as in arithmetic, where the
// cast read the leading number of the text (2006).
func TestTemporalCastToNumber(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tt (d DATE, dt DATETIME, t TIME)")
	mustExec(t, db, ctx, "INSERT INTO tt VALUES ('2006-08-10', '2006-08-10 10:11:12', '10:11:12')")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"signed", "SELECT CAST(d AS SIGNED), CAST(dt AS UNSIGNED), CAST(t AS SIGNED) FROM tt", "20060810|20060810101112|101112"},
		{"nested", "SELECT CAST(CAST('2006-08-10' AS DATE) AS SIGNED)", "20060810"},
		{"function", "SELECT CAST(CURDATE() AS SIGNED) > 20000000", "true"},
		{"string", "SELECT CAST('2006-08-10' AS SIGNED)", "2006"},
	})
}

// TestCanonicalDateTextShapes pins which strings compare as written with a
// DATE/DATETIME column (canonical ones) and which are converted first.
func TestCanonicalDateTextShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE c (d DATETIME(3))")
	mustExec(t, db, ctx, "INSERT INTO c VALUES ('2024-01-02 03:04:05.500')")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"canonical fraction", "SELECT COUNT(*) FROM c WHERE d = '2024-01-02 03:04:05.500'", "1"},
		{"canonical seconds", "SELECT COUNT(*) FROM c WHERE d > '2024-01-02 03:04:05'", "1"},
		{"loose fraction", "SELECT COUNT(*) FROM c WHERE d = '2024-1-2 3:4:5.5'", "1"},
		{"date only", "SELECT COUNT(*) FROM c WHERE d >= '2024-01-02'", "1"},
	})
}
