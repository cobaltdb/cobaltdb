package catalog

import (
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// DATE values of a set operation column that is DATETIME. A column with a
// DATE on one side and a DATETIME or TIMESTAMP on the other is a
// DATETIME in MySQL, whose DATE values read with a midnight time before
// rows are compared: '2024-01-05' and '2024-01-05 00:00:00' are one row
// of a UNION and meet in an INTERSECT. Derived set operations compared
// the texts and returned both. The engine types top-level set operations
// by their declared types (widenSetOpDates); here a column's type is
// worked out from the statement (selectTemporalTypes: column references,
// CAST AS DATE/DATETIME, NULL and the temporal expressions the engine's
// typer knows, through derived tables, views and nested set operations),
// and a column whose type is unknown on a side is left alone.

// temporalExprTyper gives the DATE, DATETIME(fsp) or TIME(fsp) type of a
// temporal expression ("" when unknown); lookup gives a column's type.
// The engine sets it (SetTemporalExprTyper) to its static typing.
var temporalExprTyper func(e query.Expression, lookup func(qualifier, column string) string) string

// SetTemporalExprTyper sets the typing of temporal expressions that
// derived set operations use to find DATETIME columns.
func SetTemporalExprTyper(fn func(e query.Expression, lookup func(qualifier, column string) string) string) {
	temporalExprTyper = fn
}

// temporalType is a result column's DATE or DATETIME type, or "NULL"
// (a NULL literal, which takes the other side's type), or "" (another or
// an unknown type).
type temporalType struct {
	kind string
	fsp  int
}

const maxTemporalTypeDepth = 32

// setOpDateWidening returns, per column of stmt, the fractional digits
// plus one of a DATETIME column whose DATE values are widened (0 for the
// other columns), or nil when no column is.
func (c *Catalog) setOpDateWidening(stmt *query.UnionStmt) []int {
	left := c.statementTemporalTypes(stmt.Left, 1)
	right := c.statementTemporalTypes(stmt.Right, 1)
	var out []int
	for i := 0; i < len(left) && i < len(right); i++ {
		t := combineTemporal(left[i], right[i])
		if t.kind == "DATETIME" && (left[i].kind == "DATE" || right[i].kind == "DATE") {
			if out == nil {
				out = make([]int, len(left))
			}
			out[i] = t.fsp + 1
		}
	}
	return out
}

// combineTemporal is the type of a set operation column of types a and b.
func combineTemporal(a, b temporalType) temporalType {
	switch {
	case a.kind == "NULL":
		return b
	case b.kind == "NULL":
		return a
	case a.kind == "" || b.kind == "":
		return temporalType{}
	case a.kind == "DATE" && b.kind == "DATE":
		return a
	}
	return temporalType{kind: "DATETIME", fsp: max(a.fsp, b.fsp)}
}

// statementTemporalTypes returns the temporal types of s's result
// columns, or nil when they cannot be told.
func (c *Catalog) statementTemporalTypes(s query.Statement, depth int) []temporalType {
	if depth > maxTemporalTypeDepth {
		return nil
	}
	switch x := s.(type) {
	case *query.SelectStmt:
		return c.selectTemporalTypes(x, depth)
	case *query.SelectStmtWithCTE:
		return c.selectTemporalTypes(x.Select, depth)
	case *query.UnionStmt:
		left := c.statementTemporalTypes(x.Left, depth+1)
		right := c.statementTemporalTypes(x.Right, depth+1)
		if len(left) != len(right) {
			return nil
		}
		out := make([]temporalType, len(left))
		for i := range left {
			out[i] = combineTemporal(left[i], right[i])
		}
		return out
	}
	return nil
}

type temporalSource struct {
	alias string
	names []string
	types []temporalType
}

// refTemporalTypes returns the column names and temporal types of a FROM
// item (nil names when unknown).
func (c *Catalog) refTemporalTypes(ref *query.TableRef, depth int) ([]string, []temporalType) {
	var sub query.Statement
	switch {
	case ref.Subquery != nil:
		sub = ref.Subquery
	case ref.SubqueryStmt != nil:
		sub = ref.SubqueryStmt
	case ref.JSONTable != nil || ref.JoinGroup != nil:
		return nil, nil
	default:
		if t, ok := c.tables[ref.Name]; ok {
			names := make([]string, len(t.Columns))
			types := make([]temporalType, len(t.Columns))
			for i, col := range t.Columns {
				names[i] = col.Name
				types[i] = declaredTemporal(col.SQLType)
			}
			return names, types
		}
		if v, ok := c.views[ref.Name]; ok {
			sub = v
		}
	}
	if sub == nil {
		return nil, nil
	}
	named := c.resultColumnCollations(sub, depth)
	types := c.statementTemporalTypes(sub, depth+1)
	if named == nil || len(named) != len(types) {
		return nil, nil
	}
	names := make([]string, len(named))
	for i, n := range named {
		names[i] = n.name
	}
	return names, types
}

func (c *Catalog) selectTemporalTypes(s *query.SelectStmt, depth int) []temporalType {
	if s == nil {
		return nil
	}
	var sources []temporalSource
	refs := []*query.TableRef{s.From}
	for _, j := range s.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		names, types := c.refTemporalTypes(ref, depth)
		sources = append(sources, temporalSource{alias, names, types})
	}
	column := func(table, name string) temporalType {
		var found *temporalType
		for _, src := range sources {
			if table != "" && !strings.EqualFold(table, src.alias) {
				continue
			}
			for i, n := range src.names {
				if strings.EqualFold(n, name) {
					if found != nil {
						return temporalType{} // ambiguous
					}
					found = &src.types[i]
				}
			}
		}
		if found == nil {
			return temporalType{}
		}
		return *found
	}
	var out []temporalType
	for _, col := range s.Columns {
		switch e := unaliased(col).(type) {
		case *query.StarExpr:
			for _, src := range sources {
				if e.Table != "" && !strings.EqualFold(e.Table, src.alias) {
					continue
				}
				if src.names == nil {
					return nil
				}
				out = append(out, src.types...)
			}
		case *query.Identifier:
			out = append(out, column("", e.Name))
		case *query.QualifiedIdentifier:
			out = append(out, column(e.Table, e.Column))
		case *query.NullLiteral:
			if e.Session == "" {
				out = append(out, temporalType{kind: "NULL"})
			} else {
				out = append(out, temporalType{})
			}
		case *query.CastExpr:
			out = append(out, castTemporal(e))
		default:
			t := temporalType{}
			if temporalExprTyper != nil {
				t = declaredTemporal(temporalExprTyper(e, func(q, name string) string {
					c := column(q, name)
					switch c.kind {
					case "DATE":
						return "DATE"
					case "DATETIME":
						if c.fsp > 0 {
							return "DATETIME(" + strconv.Itoa(c.fsp) + ")"
						}
						return "DATETIME"
					}
					return ""
				}))
			}
			out = append(out, t)
		}
	}
	return out
}

// declaredTemporal is the temporal type of a declared column type.
func declaredTemporal(sqlType string) temporalType {
	u := strings.ToUpper(strings.TrimSpace(sqlType))
	base, args := u, ""
	if i := strings.IndexByte(u, '('); i >= 0 {
		base, args = strings.TrimSpace(u[:i]), strings.TrimSuffix(strings.TrimSpace(u[i+1:]), ")")
	}
	switch base {
	case "DATE":
		return temporalType{kind: "DATE"}
	case "DATETIME", "TIMESTAMP":
		fsp, _ := strconv.Atoi(strings.TrimSpace(args))
		return temporalType{kind: "DATETIME", fsp: fsp}
	}
	return temporalType{}
}

// castTemporal is the temporal type of a CAST.
func castTemporal(e *query.CastExpr) temporalType {
	switch strings.ToUpper(e.TypeName) {
	case "DATE":
		return temporalType{kind: "DATE"}
	case "DATETIME", "TIMESTAMP":
		return temporalType{kind: "DATETIME", fsp: max(e.Length, 0)}
	}
	return temporalType{}
}

// widenDates returns row with the DATE values ('YYYY-MM-DD' texts) of the
// columns widen marks as midnight date-times of their digits (a copy when
// one changes).
func widenDates(row []interface{}, widen []int) []interface{} {
	copied := false
	for i, w := range widen {
		if w == 0 || i >= len(row) {
			continue
		}
		var text string
		switch v := row[i].(type) {
		case string:
			text = v
		case StringBox:
			text = v.String()
		default:
			continue
		}
		if len(text) != 10 || text[4] != '-' || text[7] != '-' {
			continue
		}
		if !copied {
			row = append([]interface{}(nil), row...)
			copied = true
		}
		suffix := " 00:00:00"
		if w > 1 {
			suffix += "." + strings.Repeat("0", w-1)
		}
		row[i] = text + suffix
	}
	return row
}
