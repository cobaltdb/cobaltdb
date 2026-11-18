package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestLocateUnderCaseInsensitiveCollation pins MySQL's INSTR/LOCATE/
// POSITION over a _ci column: the substring is compared, under the
// collation, with the stretch of the string of the same length in bytes,
// so case folds (LOCATE('G', 'cagri') = 3) but a letter whose accented
// form is longer in UTF-8 does not match (LOCATE('e', 'Émile') = 5,
// LOCATE('ğ', 'cagri') = 0); folding both whole strings matched them.
func TestLocateUnderCaseInsensitiveCollation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE u (id INT PRIMARY KEY, s VARCHAR(30) COLLATE utf8mb4_0900_ai_ci)")
	mustExec(t, db, ctx, "INSERT INTO u VALUES (1, 'Çağrı'), (2, 'cagri'), (5, 'olcu'), (6, 'Émile'), (9, 'cafè')")
	got := rowsToStr(t, db, ctx, "SELECT id, LOCATE('ğ', s), INSTR(s, 'G'), POSITION('ö' IN s), LOCATE('e', s), LOCATE('é', s), LOCATE('a', s, 3) FROM u ORDER BY id")
	want := "1|3|0|0|0|0|0;2|0|3|0|0|0|0;5|0|0|0|0|0|0;6|0|0|0|5|1|0;9|0|0|0|0|4|0"
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
