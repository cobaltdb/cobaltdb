package catalog

import (
	"sort"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// View columns in information_schema.COLUMNS (and so DESCRIBE and SHOW
// COLUMNS of a view): a column read from a table column reports that
// column; other columns (SUM(total), COUNT(*), a * 2) have the result
// type the engine works out for the view's body, which it binds to the
// goroutine before a query reads information_schema.COLUMNS
// (BindViewColumnTypes): typing a view takes the catalog lock, which the
// information_schema build already holds. Such columns read TEXT before,
// and views over SELECT * were not listed at all.

// ViewColumnTypes are a view's result column names and declared types
// ("" when unknown).
type ViewColumnTypes struct {
	Names, Types []string
}

var viewColumnTypeBindings sync.Map // goroutine id -> map[string]ViewColumnTypes

// BindViewColumnTypes binds the views' column types (by view name) to the
// calling goroutine until the returned function runs.
func BindViewColumnTypes(m map[string]ViewColumnTypes) func() {
	gid := goroutineID()
	prev, had := viewColumnTypeBindings.Load(gid)
	viewColumnTypeBindings.Store(gid, m)
	return func() {
		if had {
			viewColumnTypeBindings.Store(gid, prev)
			return
		}
		viewColumnTypeBindings.Delete(gid)
	}
}

func boundViewColumnTypes(view string) (ViewColumnTypes, bool) {
	v, ok := viewColumnTypeBindings.Load(goroutineID())
	if !ok {
		return ViewColumnTypes{}, false
	}
	t, ok := v.(map[string]ViewColumnTypes)[view]
	return t, ok
}

// ViewNames returns the names of the views, in order.
func (c *Catalog) ViewNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.views))
	for name := range c.views {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// viewExprColumn is the information_schema row data of a view column that
// is an expression, typed by the bound types: nullable unless a COUNT
// (MySQL: NOT NULL DEFAULT '0').
func viewExprColumn(view *TableDef, item query.Expression, name, typ string) (columnInfoValues, interface{}, bool) {
	if typ == "" {
		return columnInfoValues{}, nil, false
	}
	col := ColumnDef{Name: name, Type: storageClassOf(typ), SQLType: typ}
	ci := columnInfo(view, &col)
	ci.nullable = "YES"
	var def interface{}
	if a, ok := item.(*query.AliasExpr); ok {
		item = a.Expr
	}
	if fc, ok := item.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "COUNT") {
		ci.nullable, def = "NO", "0"
	}
	return ci, def, true
}
