package catalog

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// CheckJSONArguments refuses the arguments MySQL's JSON functions do not
// take by type (query.JSONArgumentChecker), in MySQL protocol sessions:
// a document argument that is a number, boolean or date and time value
// is 3146 (JSON_LENGTH(1), JSON_CONTAINS('[1]', 1), JSON_LENGTH(NOW())),
// JSON_QUOTE of anything but a string and JSON_UNQUOTE of a number or
// date and time value are 3064, and a binary string is 3144. Types are
// read from the syntax as refuseJSONNumber reads them; embedded sessions
// keep reading such values as JSON text.
func (ctx *EvalContext) CheckJSONArguments(name string, exprs []query.Expression, args []interface{}) error {
	if name == "JSON_OBJECT" && updateSetSequential() {
		// A key is a string: a binary one is 3144, as in MySQL.
		for i := 0; i < len(args) && i < len(exprs); i += 2 {
			if args[i] != nil && jsonArgumentKind(exprs[i], args[i], ctx) == jsonArgBinary {
				return errors.New("Cannot create a JSON value from a string with CHARACTER SET 'binary'.") //nolint:staticcheck // MySQL's message (3144)
			}
		}
		return nil
	}
	quoting := name == "JSON_QUOTE" || name == "JSON_UNQUOTE"
	positions, ok := jsonDocumentArgs[name]
	if !ok && !quoting || !updateSetSequential() {
		return nil
	}
	if quoting {
		positions = []int{0}
	}
	if len(positions) == 1 && positions[0] == -1 {
		positions = make([]int, len(args))
		for i := range positions {
			positions[i] = i
		}
	}
	fn := strings.ToLower(name)
	switch name {
	case "MEMBER_OF":
		fn = "member of"
	case "JSON_VALUE_STRICT":
		fn = "json_value"
	}
	for _, i := range positions {
		if i >= len(args) || i >= len(exprs) || args[i] == nil {
			continue
		}
		switch jsonArgumentKind(exprs[i], args[i], ctx) {
		case jsonArgBinary:
			return errors.New("Cannot create a JSON value from a string with CHARACTER SET 'binary'.") //nolint:staticcheck // MySQL's message (3144)
		case jsonArgEnum:
			if !quoting {
				return fmt.Errorf("Invalid data type for JSON data in argument %d to function %s; a JSON string or JSON type is required.", i+1, fn) //nolint:staticcheck // MySQL's message (3146)
			}
		case jsonArgNumber, jsonArgTemporal:
			if quoting {
				return fmt.Errorf("Incorrect type for argument %d in function %s.", i+1, fn) //nolint:staticcheck // MySQL's message (3064)
			}
			return fmt.Errorf("Invalid data type for JSON data in argument %d to function %s; a JSON string or JSON type is required.", i+1, fn) //nolint:staticcheck // MySQL's message (3146)
		case jsonArgJSON:
			if name == "JSON_QUOTE" {
				return fmt.Errorf("Incorrect type for argument %d in function %s.", i+1, fn) //nolint:staticcheck // MySQL's message (3064)
			}
		}
	}
	return nil
}

const (
	jsonArgText = iota
	jsonArgNumber
	jsonArgTemporal
	jsonArgBinary
	jsonArgJSON
	jsonArgEnum // an ENUM or SET column: no document, but quotable
)

// jsonArgumentKind is the type MySQL gives a JSON function's argument,
// from its syntax and value.
func jsonArgumentKind(e query.Expression, v interface{}, ctx *EvalContext) int {
	if query.JSONOperandKind(e) != 0 {
		return jsonArgJSON
	}
	switch x := unaliased(e).(type) {
	case *query.Identifier:
		if ctx.IsJSONColumn("", x.Name) {
			return jsonArgJSON
		}
	case *query.QualifiedIdentifier:
		if ctx.IsJSONColumn(x.Table, x.Column) {
			return jsonArgJSON
		}
	}
	switch val := v.(type) {
	case int, int32, int64, uint64, float32, float64, bool, query.Decimal:
		if numericSyntax(e, ctx) {
			return jsonArgNumber
		}
	case string, StringBox, []byte:
		if binarySyntax(e, ctx) {
			return jsonArgBinary
		}
		text := fmt.Sprint(val)
		if b, ok := val.([]byte); ok {
			text = string(b)
		}
		var col *ColumnDef
		switch x := unaliased(e).(type) {
		case *query.Identifier:
			col = ctx.columnNamed("", x.Name)
		case *query.QualifiedIdentifier:
			col = ctx.columnNamed(x.Table, x.Column)
		case *query.SubqueryExpr:
			col = subqueryItemColumn(x, ctx)
		default:
			if ctx.TemporalType(x, text) != "" {
				return jsonArgTemporal
			}
		}
		if col != nil && temporalColumnType(col) != "" {
			return jsonArgTemporal
		}
		if col != nil && (enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil) {
			return jsonArgEnum // JSON_TYPE(e) of an ENUM column is 3146
		}
	}
	return jsonArgText
}
