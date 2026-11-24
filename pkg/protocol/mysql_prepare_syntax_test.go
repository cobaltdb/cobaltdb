package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// COM_STMT_PREPARE parses with ParseStrict; its syntax errors are 1064
// near the token, as the text protocol's (they were 1105 "unexpected
// token").
func TestPrepareSyntaxErrorCode(t *testing.T) {
	_, err := query.ParseStrict("SELECT ? + 1 ||")
	if err == nil {
		t.Fatal("parsed")
	}
	if code, msg := mysqlErrorText(err, "db"); code != 1064 || msg != "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '' at line 1" {
		t.Errorf("got %d %q", code, msg)
	}
}
