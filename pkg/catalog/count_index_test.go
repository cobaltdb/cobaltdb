package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// indexOnlyCount answers equalities / IS NULL on an index's leading columns
// from the index, and refuses shapes whose row-by-row semantics an index
// key cannot reproduce.
func TestIndexOnlyCountShapes(t *testing.T) {
	cat := newTestCatalog(t)
	for _, sql := range []string{
		"CREATE TABLE c (id INT PRIMARY KEY, company_id INT NOT NULL, code TEXT, created DATETIME NULL, deleted_at DATETIME NULL)",
		"CREATE INDEX cd ON c (company_id, deleted_at)",
		"CREATE INDEX k ON c (code)",
		"CREATE INDEX cr ON c (created)",
		"INSERT INTO c VALUES (1, 1, 'a', '2024-01-01', NULL), (2, 1, 'b', NULL, '2024-01-01'), (3, 2, 'a', NULL, NULL), (4, 1, 'a', NULL, NULL)",
	} {
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(err)
		}
	}
	table, err := cat.getTableLocked("c")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		where string
		n     int64
		ok    bool
	}{
		{"company_id = 1 AND deleted_at IS NULL", 2, true},
		{"company_id = 1", 3, true},
		{"code = 'a'", 3, true},
		{"company_id = 1 AND id > 1", 0, false}, // not an index condition
		{"code = 0", 0, false},                  // number vs text: MySQL compares numerically
		{"created = '2024-01-01'", 0, false},    // a date equals its midnight date-time
		{"deleted_at IS NULL AND company_id = 2", 1, true},
	} {
		stmt, err := query.Parse("SELECT COUNT(*) FROM c WHERE " + c.where)
		if err != nil {
			t.Fatal(err)
		}
		n, ok := cat.indexOnlyCount(table, stmt.(*query.SelectStmt).Where, nil, "")
		if ok != c.ok || (ok && n != c.n) {
			t.Errorf("%s: (%d, %v), want (%d, %v)", c.where, n, ok, c.n, c.ok)
		}
	}
}
