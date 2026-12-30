package optimizer

import (
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"
)

func TestIndexSelectionRegression(t *testing.T) {
	o := New(nil, nil)
	st := &IndexStatistics{Columns: []string{"a", "b"}}
	score := o.scoreIndex([]string{"a"}, st)
	st.IsUnique = true
	if o.scoreIndex([]string{"a"}, st) != score {
		t.Error("prefix should not earn uniqueness bonus")
	}
	o.UpdateStatistics("t", &TableStatistics{IndexStats: map[string]*IndexStatistics{"ix": st}})
	row := &query.RowExpr{Items: []query.Expression{&query.ColumnRef{Column: "a"}, &query.Identifier{Name: "b"}}}
	if got := o.SelectBestIndex("t", row); got != "ix" {
		t.Errorf("index %q", got)
	}
}
