package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// bindViewColumnTypes binds the result types of every view for a query
// reading information_schema.COLUMNS (DESCRIBE and SHOW COLUMNS run as
// one), so view columns that are expressions report MySQL's types
// (decimal(30,2) for SUM of a DECIMAL(8,2), bigint for COUNT) instead of
// text (catalog_view_column_types.go). Other queries bind nothing.
func (db *DB) bindViewColumnTypes(sqlText string, stmt query.Statement) func() {
	if sqlText != "" && !strings.Contains(strings.ToLower(sqlText), "columns") {
		return func() {}
	}
	reads := false
	for _, t := range query.TablesReadBy(stmt) {
		if strings.EqualFold(t, "information_schema.columns") {
			reads = true
			break
		}
	}
	if !reads {
		return func() {}
	}
	names := db.catalog.ViewNames()
	if len(names) == 0 {
		return func() {}
	}
	m := make(map[string]catalog.ViewColumnTypes, len(names))
	for _, name := range names {
		body, err := db.catalog.GetView(name)
		if err != nil || body == nil {
			continue
		}
		if src, ok := db.derivedResultSource(body, withViewDepth(nil)); ok {
			types := make([]string, len(src.types))
			for i, t := range src.types {
				t = columnDeclType(t)
				if ct, ok := integerDeclColumnType(t); ok {
					t = ct // int, as CTAS makes it
				}
				if isTemporalDecl(t) {
					t = temporalDeclStatic(t) // DATE, DATETIME(3), ...; "" when unknown
				}
				types[i] = t
			}
			vt := catalog.ViewColumnTypes{Names: src.cols, Types: types}
			if origins := db.resultColumnOrigins(body, src.cols); len(origins) == len(src.cols) {
				vt.NotNull = make([]bool, len(origins))
				for i, o := range origins {
					vt.NotNull[i] = o.NotNull
				}
			}
			m[name] = vt
		}
	}
	return catalog.BindViewColumnTypes(m)
}
