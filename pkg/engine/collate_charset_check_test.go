package engine

import "testing"

// TestCollateCharsetChecks pins MySQL's checks of `literal COLLATE name`
// in MySQL sessions: an unknown collation is 1273, one of another
// character set than the literal's (its introducer's, binary for a hex
// literal, else the connection's) 1253.
func TestCollateCharsetChecks(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT 'a' COLLATE nosuch_ci":         "Unknown collation: 'nosuch_ci'",
		"SELECT x'41' COLLATE utf8mb4_bin":     "COLLATION 'utf8mb4_bin' is not valid for CHARACTER SET 'binary'",
		"SELECT 'a' COLLATE latin1_swedish_ci": "COLLATION 'latin1_swedish_ci' is not valid for CHARACTER SET 'utf8mb4'",
		"SELECT _utf8mb4'a' COLLATE utf8_bin":  "COLLATION 'utf8_bin' is not valid for CHARACTER SET 'utf8mb4'",
	} {
		if _, err := db.Query(ctx, q); err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT 'a' COLLATE utf8mb4_0900_ai_ci, _latin1'b' COLLATE latin1_bin, 1 COLLATE latin1_bin, BINARY 'c'"); got != "a,b,1,c" {
		t.Errorf("valid COLLATEs: %s", got)
	}
}
