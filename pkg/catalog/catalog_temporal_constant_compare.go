package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// WrongTemporalValueError is a string constant compared with a DATE,
// DATETIME or TIMESTAMP column that is no value of the column's type:
// MySQL 8.4 refuses the statement when it resolves it (1525,
// ER_WRONG_VALUE).
type WrongTemporalValueError struct {
	Type, Value string
}

func (e *WrongTemporalValueError) Error() string {
	return fmt.Sprintf("Incorrect %s value: '%s'", e.Type, e.Value)
}

// checkTemporalConstantComparisons refuses, in MySQL sessions, a
// comparison (=, <>, <=>, <, <=, >, >=) of a DATE, DATETIME or TIMESTAMP
// column of the statement's base tables with a string literal that is no
// value of that type ('abc', ”, '2012-02-30', '12121x', and a zero date
// or zero part the session's sql_mode refuses), as MySQL does even when
// no row is read. BETWEEN, IN lists, subqueries and TIME/YEAR columns are
// not checked, as in MySQL.
func (c *Catalog) checkTemporalConstantComparisons(stmt *query.SelectStmt) error {
	if stmt == nil || stmt.From == nil || !updateSetSequential() {
		return nil
	}
	tables := map[string]*TableDef{}
	var order []*TableDef
	add := func(ref *query.TableRef) {
		if ref == nil || ref.Name == "" || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			return
		}
		t, err := c.getTableLocked(ref.Name)
		if err != nil {
			return
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		tables[strings.ToLower(name)] = t
		order = append(order, t)
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		if j != nil {
			add(j.Table)
		}
	}
	if len(order) == 0 {
		return nil
	}
	column := func(e query.Expression) *ColumnDef {
		switch x := e.(type) {
		case *query.QualifiedIdentifier:
			if t := tables[strings.ToLower(x.Table)]; t != nil {
				if i := t.GetColumnIndex(x.Column); i >= 0 {
					return &t.Columns[i]
				}
			}
		case *query.Identifier:
			var found *ColumnDef
			for _, t := range order {
				if i := t.GetColumnIndex(x.Name); i >= 0 {
					if found != nil {
						return nil // ambiguous: reported elsewhere
					}
					found = &t.Columns[i]
				}
			}
			return found
		}
		return nil
	}
	var walk func(e query.Expression) error
	walk = func(e query.Expression) error {
		switch x := e.(type) {
		case *query.AliasExpr:
			return walk(x.Expr)
		case *query.UnaryExpr:
			return walk(x.Expr)
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenEq, query.TokenNeq, query.TokenNullSafeEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
				if err := c.checkTemporalConstant(column(x.Left), x.Right); err != nil {
					return err
				}
				if err := c.checkTemporalConstant(column(x.Right), x.Left); err != nil {
					return err
				}
				return nil
			}
			if err := walk(x.Left); err != nil {
				return err
			}
			return walk(x.Right)
		}
		return nil
	}
	exprs := append([]query.Expression{stmt.Where, stmt.Having}, stmt.Columns...)
	for _, j := range stmt.Joins {
		if j != nil {
			exprs = append(exprs, j.Condition)
		}
	}
	for _, e := range exprs {
		if e == nil {
			continue
		}
		if err := walk(e); err != nil {
			return err
		}
	}
	return nil
}

// checkTemporalConstant is the 1525 error for a string literal compared
// with col, a DATE, DATETIME or TIMESTAMP column, when the literal is no
// value of col's type.
func (c *Catalog) checkTemporalConstant(col *ColumnDef, e query.Expression) error {
	if col == nil || col.SQLType == "" {
		return nil
	}
	lit, ok := e.(*query.StringLiteral)
	if !ok {
		if lit = c.constantStringCall(e); lit == nil {
			return nil
		}
	}
	if lit.Hex {
		return nil
	}
	l := declaredLimitsFor(col.SQLType)
	var typ string
	switch l.temporal {
	case temporalDate:
		typ = "DATE"
	case temporalDatetime:
		typ = "DATETIME"
	case temporalTimestamp:
		typ = "TIMESTAMP"
	default:
		return nil
	}
	text := strings.TrimLeft(lit.Value, " \t\n\r")
	v, err := normalizeTemporalValue(text, temporalDatetime, 6)
	if err != nil {
		if t, ok := parseTruncatedDatetime(text); ok {
			// A delimited date with junk after it is read up to the
			// junk ('2024-01-01 junk', '2024-01-01 10'), with a
			// truncation note; compact digits with junk are no date.
			v, err = t.Format("2006-01-02 15:04:05"), nil
		}
	}
	if err == nil {
		if s, isText := v.(string); isText && zeroPartsRefused(s) {
			err = fmt.Errorf("zero date")
		}
	}
	if err != nil {
		return &WrongTemporalValueError{Type: typ, Value: lit.Value}
	}
	return nil
}

// zeroPartsRefused reports a date text that is the zero date or has a
// zero month or day while the statement's sql_mode refuses it
// (NO_ZERO_DATE, NO_ZERO_IN_DATE).
func zeroPartsRefused(s string) bool {
	if len(s) < 10 {
		return false
	}
	mode := boundZeroDateMode()
	if strings.HasPrefix(s, "0000-00-00") && strings.Trim(s[10:], " 0:.") == "" {
		return mode.noZeroDate
	}
	return mode.noZeroInDate && (s[5:7] == "00" || s[8:10] == "00")
}

// constantStringFunctions are deterministic string functions MySQL folds
// to a constant when all their arguments are literals.
var constantStringFunctions = map[string]bool{
	"CONCAT": true, "CONCAT_WS": true, "LOWER": true, "UPPER": true, "LCASE": true, "UCASE": true,
	"TRIM": true, "LTRIM": true, "RTRIM": true, "SUBSTRING": true, "SUBSTR": true, "LEFT": true,
	"RIGHT": true, "REPLACE": true, "LPAD": true, "RPAD": true, "REPEAT": true, "REVERSE": true,
}

// constantStringCall is the value of e, a constantStringFunctions call
// of literals (CONCAT('2024-', '01-05')), as a string literal; nil for
// other expressions.
func (c *Catalog) constantStringCall(e query.Expression) *query.StringLiteral {
	fc, ok := e.(*query.FunctionCall)
	if !ok || !constantStringFunctions[strings.ToUpper(fc.Name)] {
		return nil
	}
	for _, a := range fc.Args {
		switch x := a.(type) {
		case *query.NumberLiteral:
		case *query.StringLiteral:
			if x.Hex {
				return nil
			}
		default:
			return nil
		}
	}
	v, err := evaluateExpression(c, nil, nil, fc, nil)
	if err != nil {
		return nil
	}
	text, ok := v.(string)
	if !ok {
		return nil
	}
	return &query.StringLiteral{Value: text}
}
