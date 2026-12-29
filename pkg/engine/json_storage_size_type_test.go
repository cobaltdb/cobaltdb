package engine

import (
	"strings"
	"testing"
)

// JSON_STORAGE_SIZE and JSON_STORAGE_FREE are BIGINT, also when their
// value is NULL (a COM_STMT_PREPARE probe and a NULL result declared them
// VARCHAR).
func TestJSONStorageSizeType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows, err := db.Query(ctx, `SELECT JSON_STORAGE_SIZE(JSON_EXTRACT(CAST('{"a": 1}' AS JSON), '$.nope')), JSON_STORAGE_FREE(NULL), JSON_STORAGE_SIZE('[1]')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if got := strings.Join(rows.ColumnTypeHints(), ","); got != "BIGINT,BIGINT,BIGINT" {
		t.Errorf("types %s", got)
	}
}
