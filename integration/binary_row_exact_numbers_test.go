package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBinaryRowKeepsExactNumbers pins a row holding a BLOB next to a
// BIGINT UNSIGNED past 2^63 and an exact DECIMAL: such rows use the
// binary row encoding, whose decoder read both back as float64
// (18446744073709551615 became 1.8446744073709552e19, and a later UPDATE
// of the row failed with "out of range"). Values survive a reopen.
func TestBinaryRowKeepsExactNumbers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bin.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE p (id INT PRIMARY KEY, u BIGINT UNSIGNED, bl BLOB, d DECIMAL(30,10), n INT)")
	if _, err := db.Exec(ctx, "INSERT INTO p (id, bl, u, d, n) VALUES (?, ?, ?, '12345678901234567890.0123456789', 0)", int64(1), []byte{0, 255}, uint64(18446744073709551615)); err != nil {
		t.Fatal(err)
	}
	const want = "18446744073709551615|12345678901234567890.0123456789|1"
	q := "SELECT CAST(u AS CHAR), CAST(d AS CHAR), n FROM p"
	mustExec(t, db, ctx, "UPDATE p SET n = n + 1")
	if got := rowsToStr(t, db, ctx, q); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, q); got != want {
		t.Errorf("after reopen: got %s, want %s", got, want)
	}
}

// TestNegateMinBigint pins MySQL 8.4's 1690 for -(-2^63) of a BIGINT
// value: the engine returned the double 9.223372036854776e18.
func TestNegateMinBigint(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE b (v BIGINT)")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (-9223372036854775808)")
	if _, err := db.Query(ctx, "SELECT -v FROM b"); err == nil {
		t.Fatal("-v of -2^63: no error, want BIGINT out of range")
	}
	if got := rowsToStr(t, db, ctx, "SELECT -9223372036854775808, -(-9223372036854775807)"); got != "-9223372036854775808|9223372036854775807" {
		t.Errorf("literals: %s", got)
	}
}
