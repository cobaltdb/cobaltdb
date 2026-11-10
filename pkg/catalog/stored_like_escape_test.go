package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// exprToSQL wrote LIKE ... ESCAPE as "(a LIKE b) ESCAPE 'c'", which does
// not parse back; it writes the ESCAPE inside the parentheses now, and a
// CHECK stored in the old form is repaired when loaded.
func TestStoredLikeEscapeText(t *testing.T) {
	e, err := query.ParseExpression("x NOT LIKE 'a!%' ESCAPE '!'")
	if err != nil {
		t.Fatal(err)
	}
	text := exprToSQL(e)
	if _, err := query.ParseExpression(text); err != nil {
		t.Fatalf("%q does not parse back: %v", text, err)
	}
	for _, old := range []string{"(x LIKE 'a!%') ESCAPE '!'", "((x NOT LIKE 'it''s|%') ESCAPE '|')"} {
		parsed, err := parseStoredExpression(old, []ColumnDef{{Name: "x", Type: "TEXT"}})
		if err != nil {
			t.Fatalf("repair of %q: %v", old, err)
		}
		like, ok := parsed.(*query.LikeExpr)
		if !ok || like.Escape == nil {
			t.Fatalf("repair of %q gave %T without ESCAPE", old, parsed)
		}
	}
}
