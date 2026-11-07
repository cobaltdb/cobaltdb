package integration

import (
	"strings"
	"testing"
)

// ALTER TABLE ... ALTER INDEX i VISIBLE | INVISIBLE (MySQL 8, emitted by
// migration tools) failed to parse. It is accepted for an existing index
// and refused for a missing one (MySQL's 1176 wording).
func TestAlterIndexVisibility(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE v (id INT PRIMARY KEY, k INT, j INT, INDEX ik (k) INVISIBLE)",
		"CREATE INDEX ij ON v (j)",
		"ALTER TABLE v ALTER INDEX ik VISIBLE",
		"ALTER TABLE v ALTER INDEX ij INVISIBLE, ALTER INDEX ik INVISIBLE",
		"INSERT INTO v VALUES (1, 2, 3)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "ALTER TABLE v ALTER INDEX nope VISIBLE"); err == nil || !strings.Contains(err.Error(), "Key 'nope' doesn't exist in table 'v'") {
		t.Errorf("missing index: err = %v", err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE v ALTER INDEX ik SOMETHING"); err == nil {
		t.Error("ALTER INDEX ik SOMETHING was accepted")
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM v WHERE k = 2 AND j = 3"); got != "1" {
		t.Errorf("lookup = %q", got)
	}
}
