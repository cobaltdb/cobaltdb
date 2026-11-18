package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterModifyConversionErrors pins MySQL 8.4's errors for a MODIFY
// whose existing rows do not fit (strict mode): NULLs into NOT NULL are
// 1138 "Invalid use of NULL value" when the type stays and 1265 "Data
// truncated" when the values are converted to another type (it was 1138
// for both), and a value a shorter type of its own kind cuts is 1265 (it
// was 1406, which MySQL keeps for a change of kind).
func TestAlterModifyConversionErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (i INT, v VARCHAR(10))")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 'abc'), (NULL, '123456')")
	for q, want := range map[string]string{
		"ALTER TABLE t1 MODIFY i INT NOT NULL":    "Invalid use of NULL value",
		"ALTER TABLE t1 MODIFY i BIGINT NOT NULL": "Data truncated for column 'i' at row 2",
		"ALTER TABLE t1 MODIFY v VARCHAR(4)":      "Data truncated for column 'v' at row 2",
		"ALTER TABLE t1 MODIFY v CHAR(3)":         "too long",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
}
