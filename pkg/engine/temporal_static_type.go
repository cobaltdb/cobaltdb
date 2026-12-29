package engine

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Temporal expressions are declared temporalDecl, and a result's values
// decide DATE, DATETIME(fsp) or TIME(fsp) (temporalHint). Where there are
// no values (a view's columns, an empty CREATE TABLE ... AS SELECT, a
// prepare probe), the type MySQL gives the expression is carried in the
// declaration (temporalDeclFor: temporalDecl + ":" + type), as
// staticTemporalType works it out: date arithmetic keeps a DATE for day
// units and makes it a DATETIME for time units, DATETIME keeps its
// fractional digits, DATE()/LAST_DAY() are DATEs, ADDTIME/SUBTIME/TIMEDIFF
// take their first argument's kind with the larger precision, and so on.

func init() {
	// Derived set operations type their DATE/DATETIME columns with it.
	catalog.SetTemporalExprTyper(func(e query.Expression, lookup func(qualifier, column string) string) string {
		return staticTemporalType(e, lookup, 0)
	})
}

// temporalDeclFor is temporalDecl with expr's static type, when known.
func temporalDeclFor(expr query.Expression, lookup func(qualifier, column string) string) string {
	if t := staticTemporalType(expr, lookup, 0); t != "" {
		return temporalDecl + ":" + t
	}
	return temporalDecl
}

// isTemporalDecl reports a temporalDecl declaration, with or without a
// static type.
func isTemporalDecl(declared string) bool {
	return strings.HasPrefix(declared, temporalDecl)
}

// temporalDeclStatic is a temporalDecl declaration's static type, or "".
func temporalDeclStatic(declared string) string {
	if rest, ok := strings.CutPrefix(declared, temporalDecl+":"); ok {
		return rest
	}
	return ""
}

// temporalKindFSP splits a temporal type into its kind (DATE, DATETIME,
// TIME) and fractional digits; kind is "" for other types.
func temporalKindFSP(t string) (string, int) {
	t = strings.ToUpper(strings.TrimSpace(t))
	kind, fsp := hintBase(t), 0
	if i := strings.IndexByte(t, '('); i >= 0 {
		if j := strings.IndexByte(t[i:], ')'); j > 0 {
			fsp, _ = strconv.Atoi(strings.TrimSpace(t[i+1 : i+j]))
		}
	}
	switch kind {
	case "TIMESTAMP":
		kind = "DATETIME"
	case "DATE", "DATETIME", "TIME":
	default:
		return "", 0
	}
	return kind, fsp
}

func withFSP(kind string, fsp int) string {
	if fsp <= 0 || kind == "DATE" {
		return kind
	}
	return fmt.Sprintf("%s(%d)", kind, fsp)
}

// dayOrLargerUnit reports an INTERVAL unit that keeps a DATE a DATE.
func dayOrLargerUnit(unit string) bool {
	switch strings.ToUpper(unit) {
	case "DAY", "WEEK", "MONTH", "QUARTER", "YEAR", "YEAR_MONTH":
		return true
	}
	return false
}

// temporalArithmetic is the type of base +/- INTERVAL unit.
func temporalArithmetic(base, unit string) string {
	kind, fsp := temporalKindFSP(base)
	switch kind {
	case "DATE":
		if dayOrLargerUnit(unit) {
			return "DATE"
		}
		if strings.Contains(strings.ToUpper(unit), "MICROSECOND") {
			return "DATETIME(6)"
		}
		return "DATETIME"
	case "DATETIME":
		if strings.Contains(strings.ToUpper(unit), "MICROSECOND") {
			fsp = 6
		}
		return withFSP("DATETIME", fsp)
	case "TIME":
		// A TIME with a unit of days or more is a DATETIME on the
		// statement's day (tm + INTERVAL 1 DAY), else a TIME.
		u := strings.ToUpper(unit)
		if strings.Contains(u, "MICROSECOND") {
			fsp = 6
		}
		if dayOrLargerUnit(u) || strings.HasPrefix(u, "DAY_") {
			return withFSP("DATETIME", fsp)
		}
		return withFSP("TIME", fsp)
	}
	return ""
}

// argumentFSP is the fractional digits an ADDTIME/SUBTIME/TIMEDIFF
// argument brings: a temporal expression's, a string's own ('01:00' none,
// '00:00:01.5' one), as MySQL's prepare metadata and CREATE TABLE ... AS
// SELECT type them (a view's column metadata says 6 for any string).
func argumentFSP(e query.Expression, lookup func(qualifier, column string) string, depth int) int {
	if s, ok := e.(*query.StringLiteral); ok {
		if i := strings.LastIndexByte(s.Value, '.'); i >= 0 {
			n := 0
			for _, c := range s.Value[i+1:] {
				if c < '0' || c > '9' {
					break
				}
				n++
			}
			return min(n, 6)
		}
		return 0
	}
	kind, fsp := temporalKindFSP(staticTemporalType(e, lookup, depth+1))
	if kind != "" {
		return fsp
	}
	// A number brings its decimals: a DOUBLE's 31, capped at 6, a
	// DECIMAL's scale (TIMEDIFF(d, 2.125) is a TIME(3)).
	if query.ApproximateExpr(e, nil) || doubleColumnRef(e, lookup) {
		return 6
	}
	if scale, ok := decimalScale(e, lookup); ok {
		return min(scale, 6)
	}
	return fsp
}

// doubleColumnRef reports a reference to a FLOAT, DOUBLE or REAL column.
func doubleColumnRef(e query.Expression, lookup func(qualifier, column string) string) bool {
	if lookup == nil {
		return false
	}
	var t string
	switch x := e.(type) {
	case *query.Identifier:
		t = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		t = lookup(x.Table, x.Column)
	default:
		return false
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(t))) {
	case "FLOAT", "DOUBLE", "REAL":
		return true
	}
	return false
}

// staticTemporalType is the DATE, DATETIME(fsp) or TIME(fsp) type MySQL
// gives a temporal expression, or "" when it is not one it can tell.
func staticTemporalType(e query.Expression, lookup func(qualifier, column string) string, depth int) string {
	if depth > 16 || e == nil {
		return ""
	}
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	column := func(t string) string {
		kind, fsp := temporalKindFSP(t)
		if kind == "" {
			return ""
		}
		return withFSP(kind, fsp)
	}
	switch x := e.(type) {
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "DATE":
			return "DATE"
		case "DATETIME", "TIMESTAMP":
			return withFSP("DATETIME", x.Length)
		case "TIME":
			return withFSP("TIME", x.Length)
		}
	case *query.Identifier:
		if lookup != nil {
			return column(lookup("", x.Name))
		}
	case *query.QualifiedIdentifier:
		if lookup != nil {
			return column(lookup(x.Table, x.Column))
		}
	case *query.BinaryExpr:
		if x.Operator != query.TokenPlus && x.Operator != query.TokenMinus {
			return ""
		}
		if iv, ok := x.Right.(*query.IntervalExpr); ok {
			return temporalArithmetic(staticTemporalType(x.Left, lookup, depth+1), iv.Unit)
		}
		if iv, ok := x.Left.(*query.IntervalExpr); ok && x.Operator == query.TokenPlus {
			return temporalArithmetic(staticTemporalType(x.Right, lookup, depth+1), iv.Unit)
		}
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		arg := func(i int) query.Expression {
			if i < len(x.Args) {
				return x.Args[i]
			}
			return nil
		}
		switch name {
		case "DATE", "LAST_DAY", "MAKEDATE", "FROM_DAYS", "CURDATE", "CURRENT_DATE", "UTC_DATE":
			return "DATE"
		case "SEC_TO_TIME":
			if len(x.Args) == 1 {
				return withFSP("TIME", argumentFSP(x.Args[0], lookup, depth))
			}
			return "TIME"
		case "MAKETIME":
			if len(x.Args) == 3 {
				return withFSP("TIME", argumentFSP(x.Args[2], lookup, depth))
			}
			return "TIME"
		case "STR_TO_DATE":
			if f, ok := arg(1).(*query.StringLiteral); ok && len(x.Args) == 2 {
				return column(catalog.StrToDateType(f.Value))
			}
		case "TIME":
			if len(x.Args) == 1 {
				return withFSP("TIME", argumentFSP(x.Args[0], lookup, depth))
			}
		case "TIMESTAMP":
			if len(x.Args) == 1 {
				_, fsp := temporalKindFSP(staticTemporalType(x.Args[0], lookup, depth+1))
				return withFSP("DATETIME", fsp)
			}
			if len(x.Args) == 2 {
				// TIMESTAMP(d, t) has the wider argument's digits; an
				// argument that is no temporal value or literal, six.
				fsp := 0
				for _, a := range x.Args {
					fsp = maxInt(fsp, timestampArgumentFSP(a, lookup, depth))
				}
				return withFSP("DATETIME", fsp)
			}
		case "FROM_UNIXTIME":
			if len(x.Args) == 1 {
				return "DATETIME"
			}
		case "CONVERT_TZ":
			if len(x.Args) == 3 {
				_, fsp := temporalKindFSP(staticTemporalType(x.Args[0], lookup, depth+1))
				return withFSP("DATETIME", fsp)
			}
		case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE":
			if len(x.Args) == 2 {
				unit := "DAY" // ADDDATE(d, n) adds days
				if iv, ok := x.Args[1].(*query.IntervalExpr); ok {
					unit = iv.Unit
				}
				return temporalArithmetic(staticTemporalType(x.Args[0], lookup, depth+1), unit)
			}
		case "TIMESTAMPADD":
			if u, ok := arg(0).(*query.StringLiteral); ok && len(x.Args) == 3 {
				return temporalArithmetic(staticTemporalType(x.Args[2], lookup, depth+1), u.Value)
			}
		case "ADDTIME", "SUBTIME":
			if len(x.Args) == 2 {
				kind, _ := temporalKindFSP(staticTemporalType(x.Args[0], lookup, depth+1))
				if kind == "DATE" || kind == "" {
					return ""
				}
				return withFSP(kind, maxFSP(argumentFSP(x.Args[0], lookup, depth), argumentFSP(x.Args[1], lookup, depth)))
			}
		case "TIMEDIFF":
			if len(x.Args) == 2 {
				return withFSP("TIME", maxFSP(argumentFSP(x.Args[0], lookup, depth), argumentFSP(x.Args[1], lookup, depth)))
			}
		}
		if t, ok := currentTimeFunctionType(x); ok {
			return t
		}
	}
	return ""
}

func maxFSP(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// timestampArgumentFSP is the fractional digits TIMESTAMP(d, t) takes
// from an argument: a literal's or a temporal value's, else six.
func timestampArgumentFSP(e query.Expression, lookup func(qualifier, column string) string, depth int) int {
	switch x := e.(type) {
	case *query.StringLiteral:
		return argumentFSP(x, lookup, depth)
	case *query.NullLiteral:
		return 0
	case *query.NumberLiteral:
		if i := strings.IndexByte(x.Raw, '.'); i >= 0 && !strings.ContainsAny(x.Raw, "eE") {
			return min(len(x.Raw)-i-1, 6)
		}
		return 0
	}
	if kind, fsp := temporalKindFSP(staticTemporalType(e, lookup, depth+1)); kind != "" {
		return fsp
	}
	return 6
}
