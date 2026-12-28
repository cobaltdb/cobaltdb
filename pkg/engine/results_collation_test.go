package engine

import (
	"context"
	"testing"
)

// TestResultsCollationID: result metadata names character_set_results'
// collation as it was set: the handshake's, SET NAMES cs COLLATE c, else
// the set's default (utf8mb4_0900_ai_ci, 255), as MySQL's does.
func TestResultsCollationID(t *testing.T) {
	db := mustOpenMem(t)
	sess := NewSession()
	ctx := WithSession(context.Background(), sess)
	sess.SetConnectionCharset("utf8mb4")
	sess.SetConnectionCollation("utf8mb4_general_ci")
	if got := sess.ResultsCollationID(); got != 45 {
		t.Errorf("handshake utf8mb4_general_ci: %d, want 45", got)
	}
	for _, c := range []struct {
		stmt string
		want uint16
	}{
		{"SET NAMES utf8mb4", 255},
		{"SET NAMES utf8mb4 COLLATE utf8mb4_bin", 46},
		{"SET character_set_results = utf8mb4", 255},
		{"SET NAMES latin1 COLLATE latin1_bin", 47},
		{"SET NAMES utf8mb4 COLLATE utf8mb4_0900_as_cs", 278},
		{"SET character_set_results = binary", 63},
		{"SET character_set_results = NULL", 0},
	} {
		if _, err := db.Exec(ctx, c.stmt); err != nil {
			t.Fatalf("%s: %v", c.stmt, err)
		}
		if got := sess.ResultsCollationID(); got != c.want {
			t.Errorf("%s: %d, want %d", c.stmt, got, c.want)
		}
	}
}
