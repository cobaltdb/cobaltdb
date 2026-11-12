package query

import (
	"fmt"
	"reflect"
	"strings"
)

// inlineCTEs rewrites every table reference to one of ctes in stmt (FROM,
// JOIN, USING and nested subqueries) into a derived table running the
// CTE's query, so WITH ... UPDATE / DELETE work without CTE support in
// those paths. A later CTE may use an earlier one. Recursive CTEs cannot be
// inlined.
func inlineCTEs(stmt Statement, ctes []*CTEDef) error {
	defs := map[string]*CTEDef{}
	for _, cte := range ctes {
		body := CloneStatement(cte.Query)
		replaceCTERefs(reflect.ValueOf(body), defs)
		def := &CTEDef{Name: cte.Name, Columns: cte.Columns, Query: body}
		if len(cte.Columns) > 0 {
			sel, ok := body.(*SelectStmt)
			if !ok || len(sel.Columns) != len(cte.Columns) {
				return fmt.Errorf("CTE %s: column list does not match its query", cte.Name)
			}
			for i, col := range sel.Columns {
				if ae, isAlias := col.(*AliasExpr); isAlias {
					col = ae.Expr
				}
				sel.Columns[i] = &AliasExpr{Expr: col, Alias: cte.Columns[i]}
			}
		}
		defs[strings.ToLower(cte.Name)] = def
	}
	replaceCTERefs(reflect.ValueOf(stmt), defs)
	return nil
}

// InlineCTEs is inlineCTEs for the engine (materialized recursive CTEs).
func InlineCTEs(stmt Statement, ctes []*CTEDef) error { return inlineCTEs(stmt, ctes) }

// replaceCTERefs walks an AST value and turns references to defs into
// derived tables.
func replaceCTERefs(v reflect.Value, defs map[string]*CTEDef) {
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return
		}
		if with, ok := v.Interface().(*SelectStmtWithCTE); ok {
			// A nested WITH (a derived table's) shadows CTEs of its names.
			inner := defs
			for _, cte := range with.CTEs {
				if cte == nil {
					continue
				}
				if _, shadowed := inner[strings.ToLower(cte.Name)]; shadowed {
					if len(inner) == len(defs) {
						inner = make(map[string]*CTEDef, len(defs))
						for k, d := range defs {
							inner[k] = d
						}
					}
					delete(inner, strings.ToLower(cte.Name))
				}
			}
			replaceCTERefs(v.Elem(), inner)
			return
		}
		if ref, ok := v.Interface().(*TableRef); ok {
			if ref.Subquery == nil && ref.SubqueryStmt == nil {
				if def, found := defs[strings.ToLower(ref.Name)]; found {
					body := CloneStatement(def.Query)
					if sel, isSelect := body.(*SelectStmt); isSelect {
						ref.Subquery = sel
					} else {
						ref.SubqueryStmt = body
					}
					if ref.Alias == "" {
						ref.Alias = ref.Name
					}
					ref.Name = ref.Alias
					return
				}
			}
		}
		replaceCTERefs(v.Elem(), defs)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				replaceCTERefs(v.Field(i), defs)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			replaceCTERefs(v.Index(i), defs)
		}
	}
}

// WithStatementKind returns the statement class of SQL starting with WITH:
// "INSERT", "UPDATE" or "DELETE" for WITH ... INSERT|REPLACE|UPDATE|DELETE
// and "SELECT" otherwise (also when it does not parse). Servers that route
// by the first keyword must not treat a data-changing WITH as a read.
func WithStatementKind(sql string) string {
	stmt, err := Parse(sql)
	if err != nil {
		return "SELECT"
	}
	switch stmt.(type) {
	case *InsertStmt:
		return "INSERT"
	case *UpdateStmt:
		return "UPDATE"
	case *DeleteStmt:
		return "DELETE"
	}
	return "SELECT"
}
