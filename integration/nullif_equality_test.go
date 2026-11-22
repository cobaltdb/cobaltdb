package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestNullIfComparesLikeEquals pins MySQL 8.4: NULLIF(a, b) is CASE WHEN
// a = b THEN NULL ELSE a END, so it compares under the operands'
// collation (a _ci column equals 'ABC'; a _bin one does not) and reads a
// string compared with a number as its leading number. It compared the
// values byte-wise and by type.
func TestNullIfComparesLikeEquals(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE n1 (s VARCHAR(10) COLLATE utf8mb4_general_ci, b VARCHAR(10) COLLATE utf8mb4_bin)")
	mustExec(t, db, ctx, "INSERT INTO n1 VALUES ('abc', 'abc')")
	for q, want := range map[string]string{
		"SELECT NULLIF(0, 'abc'), NULLIF(1, '1x'), NULLIF(2, 3), NULLIF(NULL, 1), NULLIF(1, NULL)": "NULL|NULL|2|NULL|1",
		"SELECT NULLIF(s, 'ABC'), NULLIF(b, 'ABC'), NULLIF('ABC', s), NULLIF(s, b) FROM n1":        "NULL|abc|NULL|NULL",
		"SELECT COUNT(*) FROM n1 WHERE NULLIF(s, 'ABC') IS NULL":                                   "1",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
