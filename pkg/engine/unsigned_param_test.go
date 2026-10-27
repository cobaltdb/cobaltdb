package engine

import (
	"context"
	"math"
	"testing"
)

// Unsigned 64-bit parameters (BIGINT UNSIGNED binds over the MySQL protocol)
// used to be stored wrapped: 2^64-1 read back as -1, 2^63 as MinInt64. Values
// that fit are now stored exactly, and values beyond the signed 64-bit range
// are rejected instead of changing sign.
func TestUnsignedParametersAreNotWrapped(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE u (id INT PRIMARY KEY, n INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO u VALUES (1, ?)", uint64(math.MaxInt64)); err != nil {
		t.Fatalf("insert MaxInt64 as uint64: %v", err)
	}
	assertScalar(t, db, "SELECT n FROM u WHERE id = 1", int64(math.MaxInt64))
	for _, v := range []uint64{1 << 63, math.MaxUint64} {
		if _, err := db.Exec(ctx, "INSERT INTO u VALUES (2, ?)", v); err == nil {
			t.Errorf("uint64 %d was stored; it does not fit a signed 64-bit INTEGER", v)
		}
	}
	assertScalar(t, db, "SELECT COUNT(*) FROM u", int64(1))
}
