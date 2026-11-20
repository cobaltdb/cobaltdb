package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestFoldedIndexOldRulesRebuilt pins the migration of folded indexes built
// before the per-collation fold (IndexDef.FoldVersion 0): they are listed
// for the rebuild the engine runs on open, and REINDEX gives them the
// current version.
func TestFoldedIndexOldRulesRebuilt(t *testing.T) {
	c := newTestCatalog(t)
	stmt, err := query.Parse("CREATE TABLE fv (id INTEGER PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTable(stmt.(*query.CreateTableStmt)); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateIndex(&query.CreateIndexStmt{Index: "fv_s", Table: "fv", Columns: []string{"s"}, Unique: true}); err != nil {
		t.Fatal(err)
	}
	idx := c.indexes["fv_s"]
	if idx == nil || !idx.Folded || idx.FoldVersion != CurrentFoldVersion {
		t.Fatalf("new index: %+v", idx)
	}
	if got := c.IndexesWithoutNullEntries(); len(got) != 0 {
		t.Fatalf("current index listed for rebuild: %v", got)
	}
	idx.FoldVersion = 0
	if got := c.IndexesWithoutNullEntries(); len(got) != 1 || got[0] != "fv" {
		t.Fatalf("old folded index not listed for rebuild: %v", got)
	}
	if err := c.Reindex("fv"); err != nil {
		t.Fatal(err)
	}
	if idx := c.indexes["fv_s"]; !idx.Folded || idx.FoldVersion != CurrentFoldVersion {
		t.Fatalf("rebuilt index: %+v", idx)
	}
}

// TestFoldKinds pins the fold of each collation kind on the letters where
// MySQL's collations differ.
func TestFoldKinds(t *testing.T) {
	for _, c := range []struct {
		collation string
		a, b      string
		equal     bool
	}{
		{"utf8mb4_general_ci", "ı", "i", true},
		{"utf8mb4_general_ci", "ß", "s", true},
		{"utf8mb4_general_ci", "Ø", "o", false},
		{"utf8mb4_unicode_ci", "ı", "i", false},
		{"utf8mb4_unicode_ci", "ß", "ss", true},
		{"utf8mb4_unicode_ci", "æ", "ae", false},
		{"utf8mb4_0900_ai_ci", "æ", "ae", true},
		{"utf8mb4_0900_ai_ci", "Ø", "o", true},
		{"utf8mb4_0900_ai_ci", "İ", "i", true},
		{"utf8mb4_tr_0900_ai_ci", "I", "ı", true},
		{"utf8mb4_tr_0900_ai_ci", "I", "i", false},
		{"utf8mb4_tr_0900_ai_ci", "ç", "c", false},
		{"utf8mb4_tr_0900_ai_ci", "Í", "ı", true},
		{"utf8mb4_turkish_ci", "Í", "i", true},
		{"utf8mb4_turkish_ci", "ş", "s", false},
		{"utf8mb4_0900_as_ci", "É", "é", true},
		{"utf8mb4_0900_as_ci", "é", "e", false},
		{"latin1_swedish_ci", "ı", "i", true},
	} {
		k := collationFoldKind(normalizeCollation(c.collation))
		if got := k.foldString(c.a) == k.foldString(c.b); got != c.equal {
			t.Errorf("%s: %q = %q is %v, want %v", c.collation, c.a, c.b, got, c.equal)
		}
	}
	// Ordering: a letter of its own sorts after its base letter's words.
	tr := collationFoldKind("utf8mb4_tr_0900_ai_ci")
	if !(tr.foldString("hz") < tr.foldString("ılık") && tr.foldString("ılık") < tr.foldString("ilik")) {
		t.Error("utf8mb4_tr_0900_ai_ci: want hz < ılık < ilik")
	}
	uca := collationFoldKind("utf8mb4_0900_ai_ci")
	if !(uca.foldString("izmir") < uca.foldString("ılık") && uca.foldString("ılık") < uca.foldString("jale")) {
		t.Error("utf8mb4_0900_ai_ci: want izmir < ılık < jale")
	}
	if got := uca.foldLikeString("ılık"); len([]rune(got)) != 4 {
		t.Errorf("LIKE fold of ılık has %d characters, want 4", len([]rune(got)))
	}
}
