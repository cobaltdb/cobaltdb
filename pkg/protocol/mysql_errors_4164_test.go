package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestMySQLWarningVersionCommentNoSpace4164(t *testing.T) {
	if code := mysqlErrorCode(query.VersionCommentNoSpace); code != 4164 {
		t.Fatalf("mysqlErrorCode(VersionCommentNoSpace) = %d, want 4164", code)
	}
}
