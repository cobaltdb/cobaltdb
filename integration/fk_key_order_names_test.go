package integration

import (
	"context"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL lists a foreign key's generated index where the key is defined in
// CREATE TABLE, and numbers unnamed keys t_ibfk_N among the unnamed ones
// only. CobaltDB listed generated indexes after the table's own keys and
// counted every foreign key (Flyway's migrations showed `KEY
// fk_orders_customer` last; `FOREIGN KEY (d)` after a named key was
// t_ibfk_2). Expected values are MySQL 8.4's; the order survives a reopen.
func TestForeignKeyIndexOrderAndNames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fk.db")
	db, err := engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ko1 (id BIGINT PRIMARY KEY, u INT UNIQUE)")
	mustExec(t, db, ctx, "CREATE TABLE ko3 (id BIGINT PRIMARY KEY, cid BIGINT, d BIGINT, s INT, e INT, f INT, KEY idx_s (s), "+
		"CONSTRAINT fk_c FOREIGN KEY (cid) REFERENCES ko1 (id), KEY idx_e (e), FOREIGN KEY (d) REFERENCES ko1 (id), "+
		"UNIQUE KEY uf (f), FOREIGN KEY (f) REFERENCES ko1 (u))")
	keyLine := regexp.MustCompile("(?m)^  ((?:UNIQUE )?KEY|CONSTRAINT) `([^`]+)`")
	keys := func(db *engine.DB) string {
		t.Helper()
		var out []string
		for _, m := range keyLine.FindAllStringSubmatch(strings.ReplaceAll(rowsToStr(t, db, ctx, "SHOW CREATE TABLE ko3"), `\n`, "\n"), -1) {
			out = append(out, m[2])
		}
		return strings.Join(out, ",")
	}
	want := "uf,idx_s,fk_c,idx_e,d,fk_c,ko3_ibfk_1,ko3_ibfk_2"
	if got := keys(db); got != want {
		t.Errorf("keys = %s, want %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE TABLE_NAME = 'ko3' ORDER BY 1"); got != "fk_c;ko3_ibfk_1;ko3_ibfk_2" {
		t.Errorf("REFERENTIAL_CONSTRAINTS = %s", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE ko3 DROP FOREIGN KEY ko3_ibfk_1")
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE TABLE_NAME = 'ko3' ORDER BY 1"); got != "fk_c;ko3_ibfk_2" {
		t.Errorf("after DROP FOREIGN KEY ko3_ibfk_1: %s", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got, want := keys(db), "uf,idx_s,fk_c,idx_e,d,fk_c,ko3_ibfk_2"; got != want {
		t.Errorf("after reopen keys = %s, want %s", got, want)
	}
}
