package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A regular expression call mixing a binary and a character string is
// MySQL's 3995 (HY000).
func TestMySQLErrorCodeCharsetMismatch(t *testing.T) {
	err := &query.CharsetMismatchError{Left: "binary", Right: "utf8mb4_0900_ai_ci", Function: "regexp_like"}
	if code := mysqlErrorCode(err); code != 3995 {
		t.Fatalf("code %d, want 3995", code)
	}
	if state := mysqlSQLState(3995); state != "HY000" {
		t.Fatalf("SQLSTATE %s", state)
	}
}
