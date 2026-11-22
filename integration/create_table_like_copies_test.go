package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCreateTableLikeRenamesChecksAndKeepsKeyParts pins MySQL 8.4's
// CREATE TABLE ... LIKE: every copied CHECK, named or not, becomes
// <new>_chk_1, _2, ... in the order SHOW CREATE TABLE lists the source's
// (constraint names are unique per schema; named ones kept their name),
// and key part options - prefix lengths, DESC - are copied (they were
// dropped).
func TestCreateTableLikeRenamesChecksAndKeepsKeyParts(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE q (a INT CHECK (a > 0), b INT, x VARCHAR(30), CONSTRAINT zz CHECK (b > 1), CONSTRAINT aa CHECK (b < 100), CONSTRAINT `Mm` CHECK (a <> 2), KEY kx (x(10)), KEY kxb (x(4), b DESC))")
	mustExec(t, db, ctx, "CREATE TABLE q2 LIKE q")
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE q2")
	for _, want := range []string{
		"KEY `kx` (`x`(10))",
		"KEY `kxb` (`x`(4),`b` DESC)",
		"CONSTRAINT `q2_chk_1` CHECK ((`b` < 100))",
		"CONSTRAINT `q2_chk_2` CHECK ((`a` <> 2))",
		"CONSTRAINT `q2_chk_3` CHECK ((`a` > 0))",
		"CONSTRAINT `q2_chk_4` CHECK ((`b` > 1))",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE q2 lacks %s:\n%s", want, got)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO q2 (a, b) VALUES (2, 5)"); err == nil || !strings.Contains(err.Error(), "q2_chk_2") {
		t.Errorf("violating insert: %v, want q2_chk_2", err)
	}
}
