package catalog

import (
	"reflect"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

var expressionInterfaceType = reflect.TypeOf((*query.Expression)(nil)).Elem()

// BindRoutineVariables returns a copy of stmt in which every unqualified
// identifier in an expression position that names a stored program
// variable or parameter (values, keyed by lower-case name) is replaced by
// the value as a literal: in subqueries, derived tables, JOIN conditions
// and INSERT ... SELECT too. As in MySQL, a variable wins over a column of
// the same name; qualified references (t.c) stay columns. stmt itself is
// returned when nothing is replaced.
func BindRoutineVariables(stmt query.Statement, values map[string]interface{}) query.Statement {
	if stmt == nil || len(values) == 0 {
		return stmt
	}
	cloned := query.CloneStatement(stmt)
	if cloned == nil {
		return stmt
	}
	if !replaceRoutineIdentifiers(reflect.ValueOf(cloned), values) {
		return stmt
	}
	return cloned
}

// BindRoutineExpression is BindRoutineVariables for one expression.
func BindRoutineExpression(expr query.Expression, values map[string]interface{}) query.Expression {
	if expr == nil || len(values) == 0 {
		return expr
	}
	holder := struct{ E query.Expression }{query.CloneExpression(expr)}
	replaceRoutineIdentifiers(reflect.ValueOf(&holder).Elem(), values)
	return holder.E
}

func replaceRoutineIdentifiers(v reflect.Value, values map[string]interface{}) bool {
	changed := false
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return false
		}
		if id, ok := v.Interface().(*query.Identifier); ok {
			if val, isVar := values[strings.ToLower(id.Name)]; isVar && v.CanSet() && v.Type() == expressionInterfaceType {
				v.Set(reflect.ValueOf(RoutineValueLiteral(val)))
				return true
			}
			return false
		}
		return replaceRoutineIdentifiers(v.Elem(), values)
	case reflect.Pointer:
		if !v.IsNil() {
			return replaceRoutineIdentifiers(v.Elem(), values)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() && replaceRoutineIdentifiers(v.Field(i), values) {
				changed = true
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if replaceRoutineIdentifiers(v.Index(i), values) {
				changed = true
			}
		}
	}
	return changed
}

// RoutineValueLiteral is a value as a literal expression; integers keep
// their digits (Raw) so values past 2^53 are not rounded through float64.
func RoutineValueLiteral(val interface{}) query.Expression {
	switch v := val.(type) {
	case RoutineDecimal:
		// A DECIMAL(p,s) variable reads with its scale: DECLARE x
		// DECIMAL(6,3) DEFAULT 1.5 prints 1.500, and price * x has scale
		// s + 2 (the literal's decimal digits give the scale).
		if f, ok := toFloat64(v.Value); ok {
			if text, ok := query.FormatDecimalText(strconv.FormatFloat(f, 'f', -1, 64), v.Scale); ok {
				return &query.NumberLiteral{Value: f, Raw: text}
			}
		}
		return RoutineValueLiteral(v.Value)
	case string:
		return &query.StringLiteral{Value: v}
	case int:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.Itoa(v)}
	case int64:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatInt(v, 10)}
	case float64:
		return &query.NumberLiteral{Value: v}
	case bool:
		return &query.BooleanLiteral{Value: v}
	case nil:
		return &query.NullLiteral{}
	default:
		return &query.StringLiteral{Value: ValueToStringKey(v)}
	}
}

// SubstituteIdentifiers returns a copy of expr with each unqualified
// identifier named in exprs (lower-case keys) replaced by its expression,
// and ok false when expr reads a column exprs does not hold.
func SubstituteIdentifiers(expr query.Expression, exprs map[string]query.Expression) (query.Expression, bool) {
	holder := struct{ E query.Expression }{query.CloneExpression(expr)}
	complete := true
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return
			}
			if id, ok := v.Interface().(*query.Identifier); ok {
				if e, found := exprs[strings.ToLower(id.Name)]; found && v.CanSet() && v.Type() == expressionInterfaceType {
					v.Set(reflect.ValueOf(query.CloneExpression(e)))
				} else {
					complete = false
				}
				return
			}
			walk(v.Elem())
		case reflect.Pointer:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(&holder).Elem())
	return holder.E, complete
}

// RoutineDecimal is the value of a stored program variable declared
// DECIMAL(p, Scale), bound into statements as a literal with that scale.
type RoutineDecimal struct {
	Value interface{}
	Scale int
}
