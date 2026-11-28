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
	// NotNull marks the columns MySQL types NOT NULL (expressions that
	// cannot be NULL); nil when unknown.
	NotNull []bool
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
func viewExprColumn(view *TableDef, item query.Expression, name, typ string, notNull bool) (columnInfoValues, interface{}, bool) {
	if typ == "" {
		return columnInfoValues{}, nil, false
	}
	col := ColumnDef{Name: name, Type: storageClassOf(typ), SQLType: typ}
	if view != nil && view.Collation != "" && columnTakesCollation(&col) {
		col.Collation = view.Collation // the database's, not utf8mb4_bin
	}
	ci := columnInfo(view, &col)
	ci.nullable = "YES"
	var def interface{}
	if notNull {
		// MySQL: an expression that cannot be NULL is NOT NULL, with its
		// type's zero value as the default (0.00, '', 0000-00-00).
		ci.nullable = "NO"
		def = viewColumnZeroDefault(ci.dataType, ci.columnType, ci.scale, ci.datetimePrecision)
	}
	if a, ok := item.(*query.AliasExpr); ok {
		item = a.Expr
	}
	if fc, ok := item.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "COUNT") {
		ci.nullable, def = "NO", "0"
	}
	return ci, def, true
}

// viewColumnZeroDefault is the COLUMN_DEFAULT MySQL lists for a NOT NULL
// view column computed by an expression: the zero value of its type
// (nil for TEXT, BLOB, JSON and types without one).
func viewColumnZeroDefault(dataType, columnType string, scale, fsp interface{}) interface{} {
	digits := func(v interface{}) int {
		if n, ok := v.(int64); ok {
			return int(n)
		}
		if n, ok := v.(int); ok {
			return n
		}
		return 0
	}
	switch strings.ToLower(dataType) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "float", "double", "real":
		return "0"
	case "decimal", "numeric":
		if s := digits(scale); s > 0 {
			return "0." + strings.Repeat("0", s)
		}
		return "0"
	case "date":
		return "0000-00-00"
	case "datetime", "timestamp":
		if f := digits(fsp); f > 0 {
			return "0000-00-00 00:00:00." + strings.Repeat("0", f)
		}
		return "0000-00-00 00:00:00"
	case "varchar", "char", "varbinary", "binary":
		return ""
	}
	return nil
}
