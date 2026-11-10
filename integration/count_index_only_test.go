package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// COUNT(*) whose WHERE is equalities / IS NULL on an index's leading
// columns counts the index entries (Laravel's paginator count runs on every
// page: 22 ms for 17,000 matching rows, now without reading them). The
// counts equal those of the same conditions evaluated row by row, after
// deletes, updates to and from NULL, case-insensitive columns, and with
// the shapes it must leave to the row path.
func TestIndexOnlyCount(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, company_id INT NOT NULL, status VARCHAR(10) NOT NULL COLLATE utf8mb4_general_ci, code VARCHAR(10), created DATETIME NULL, deleted_at DATETIME NULL, KEY cd (company_id, deleted_at), KEY cs (company_id, status), KEY k (code), KEY cr (created))")
	var sb strings.Builder
	for n := 0; n < 20000; n++ {
		if n > 0 {
			sb.WriteString(",")
		}
		del := "NULL"
		if n%5 == 0 {
			del = "'2024-01-01 00:00:00'"
		}
		fmt.Fprintf(&sb, "(%d, %d, '%s', 'k%d', '2024-01-0%d', %s)", n, n%3, []string{"Open", "paid"}[n%2], n%7, n%9+1, del)
	}
	mustExec(t, db, ctx, "INSERT INTO c VALUES "+sb.String())
	mustExec(t, db, ctx, "DELETE FROM c WHERE id % 11 = 0")
	mustExec(t, db, ctx, "UPDATE c SET deleted_at = NULL WHERE id % 13 = 0")
	mustExec(t, db, ctx, "UPDATE c SET deleted_at = '2025-01-01' WHERE id % 17 = 0")
	for _, p := range [][2]string{
		{"SELECT COUNT(*) FROM c WHERE company_id = 1 AND deleted_at IS NULL", "SELECT COUNT(*) FROM c WHERE company_id + 0 = 1 AND deleted_at IS NULL"},
		{"SELECT COUNT(*) AS aggregate FROM c WHERE c.company_id = 2", "SELECT COUNT(*) FROM c WHERE company_id + 0 = 2"},
		{"SELECT COUNT(*) FROM c WHERE company_id = 1 AND status = 'OPEN'", "SELECT COUNT(*) FROM c WHERE company_id + 0 = 1 AND status = 'OPEN'"},
		{"SELECT COUNT(*) FROM c WHERE code = 'k3'", "SELECT COUNT(*) FROM c WHERE CONCAT(code) = 'k3'"},
		{"SELECT COUNT(*) FROM c WHERE company_id = 1 AND id > 100", "SELECT COUNT(*) FROM c WHERE company_id + 0 = 1 AND id > 100"},
		{"SELECT COUNT(*) FROM c WHERE created = '2024-01-03'", "SELECT COUNT(*) FROM c WHERE created + 0 = 20240103000000"},
		{"SELECT COUNT(*) FROM c WHERE company_id = '1'", "SELECT COUNT(*) FROM c WHERE company_id + 0 = 1"},
	} {
		got, want := rowsToStr(t, db, ctx, p[0]), rowsToStr(t, db, ctx, p[1])
		if got != want {
			t.Errorf("%s = %s, want %s (%s)", p[0], got, want, p[1])
		}
	}
	start := time.Now()
	for i := 0; i < 20; i++ {
		rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM c WHERE company_id = 1 AND deleted_at IS NULL")
	}
	t.Logf("indexed count: %v per query", time.Since(start)/20)
}
