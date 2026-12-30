package engine

import (
	"strings"
	"testing"
)

func TestUnnamedUniqueOptions(t *testing.T) {
	for _, keyword := range []string{"UNIQUE", "UNIQUE KEY", "UNIQUE INDEX"} {
		t.Run(keyword, func(t *testing.T) {
			db, ctx := mysqlWriteSession(t)
			execAll(t, db, ctx, "CREATE TABLE p (a VARCHAR(20), "+keyword+" (a(3) DESC) COMMENT 'memo' INVISIBLE)",
				"INSERT INTO p VALUES ('abcdef'), ('abdxyz')")
			indexes := db.catalog.GetTableIndexes("p")
			if len(indexes) != 1 {
				t.Fatalf("expected one index, got %d", len(indexes))
			}
			idx := indexes[0]
			if idx.Name != "a" || idx.Comment != "memo" || !idx.Invisible || len(idx.ColumnOptions) != 1 || !strings.Contains(idx.ColumnOptions[0], "DESC") {
				t.Fatalf("unexpected index definition %+v", idx)
			}
			_, err := db.Exec(ctx, "INSERT INTO p VALUES ('abcxyz')")
			if err == nil || !strings.Contains(err.Error(), "duplicate") {
				t.Fatalf("expected duplicate prefix, got %v", err)
			}
		})
	}
}
