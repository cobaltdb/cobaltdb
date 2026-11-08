package catalog

import "testing"

// Databases written before identifiers were quoted hold checks such as
// `order >= 0`; loading them must still work (parseStoredExpression).
func TestParseStoredExpressionRepairsKeywordNames(t *testing.T) {
	cols := []ColumnDef{{Name: "id"}, {Name: "order"}, {Name: "key"}}
	for _, text := range []string{"order >= 0", "(order >= 0 AND key <> 'order')", "id > 0"} {
		if _, err := parseStoredExpression(text, cols); err != nil {
			t.Errorf("%q: %v", text, err)
		}
	}
	if _, err := parseStoredExpression("order >= ", cols); err == nil {
		t.Error("a broken expression parsed")
	}
}
