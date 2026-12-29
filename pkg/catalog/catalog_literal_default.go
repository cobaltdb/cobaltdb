package catalog

import (
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// storedLiteralDefault is a column's literal DEFAULT converted as the
// column stores it, for the defaults whose written text MySQL does not
// show: hex and bit literals (INT DEFAULT 0x41 is 65, CHAR 'A', YEAR
// 2065), TRUE/FALSE outside integer columns, any literal of a YEAR,
// DATE/DATETIME/TIMESTAMP, TIME, BIT, BINARY/VARBINARY or FLOAT column
// (DATE DEFAULT 101 is 2000-01-01, YEAR DEFAULT 0 is 0000, BIT 1.5 is
// b'10'), and a quoted number with spaces in a numeric column ('  7' is
// 7.00). ok is false for other defaults, which keep their own paths.
func storedLiteralDefault(col *ColumnDef) (interface{}, bool) {
	if col == nil || col.DefaultIsExpr || col.SQLType == "" || col.Default == "" || strings.EqualFold(col.Default, "NULL") {
		return nil, false
	}
	expr, err := query.ParseExpression(col.Default)
	if err != nil {
		return nil, false
	}
	var hexLit, boolLit, quoted bool
	switch x := expr.(type) {
	case *query.StringLiteral:
		hexLit = x.Hex
		quoted = !x.Hex
	case *query.BooleanLiteral:
		boolLit = true
	case *query.NumberLiteral:
	case *query.UnaryExpr:
		if _, ok := x.Expr.(*query.NumberLiteral); !ok {
			return nil, false
		}
	default:
		return nil, false
	}
	l := declaredLimitsFor(col.SQLType)
	if l == nil {
		return nil, false
	}
	d, _ := mysqlDeclaredColumnType(col.SQLType)
	numeric := col.Type == "INTEGER" || col.Type == "REAL" || l.isDecimal
	floatType := d.dataType == "float" && d.scale == nil
	binary := d.dataType == "binary" || d.dataType == "varbinary"
	special := l.isYear || l.isTime || l.temporal != temporalNone || l.isBit || binary || floatType
	spaced := false
	if s, ok := expr.(*query.StringLiteral); ok && quoted && numeric {
		spaced = strings.TrimSpace(s.Value) != s.Value
	}
	if !hexLit && !(boolLit && !(numeric && !special)) && !special && !spaced {
		return nil, false
	}
	v, err := EvalExpression(expr, nil)
	if err != nil || v == nil {
		return nil, false
	}
	stored, err := ColumnStoredValue(col, hexForColumn(expr, col, v))
	if err != nil || stored == nil {
		return nil, false
	}
	return stored, true
}

// literalDefaultTexts are SHOW CREATE TABLE's quoted text and
// COLUMN_DEFAULT's value of storedLiteralDefault's value.
func literalDefaultTexts(col *ColumnDef) (show string, value string, ok bool) {
	v, ok := storedLiteralDefault(col)
	if !ok {
		return "", "", false
	}
	l := declaredLimitsFor(col.SQLType)
	d, _ := mysqlDeclaredColumnType(col.SQLType)
	quote := func(s string) string {
		return "'" + strings.NewReplacer(`\`, `\\`, "'", "''", "\x00", `\0`).Replace(s) + "'"
	}
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case StringBox:
		text = x.String()
	case []byte:
		text = string(x)
	case int64:
		text = strconv.FormatInt(x, 10)
	case uint64:
		text = strconv.FormatUint(x, 10)
	case float64:
		switch s, scaled := d.scale.(int64); {
		case scaled:
			text = strconv.FormatFloat(x, 'f', int(s), 64)
		case d.dataType == "float":
			text = query.MySQLFloatText(x)
		default:
			text = strconv.FormatFloat(x, 'f', -1, 64)
		}
	case float32:
		text = query.MySQLFloatText(float64(x))
	case query.Decimal:
		text = string(x)
	default:
		return "", "", false
	}
	switch {
	case l.isBit:
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			if bits, isBytes := v.(string); isBytes {
				n = 0
				for _, b := range []byte(bits) {
					n = n<<8 | uint64(b)
				}
			} else {
				return "", "", false
			}
		}
		bits := "b'" + strconv.FormatUint(n, 2) + "'"
		return bits, bits, true
	case d.dataType == "binary" || d.dataType == "varbinary":
		trimmed := strings.TrimRight(text, "\x00")
		if d.dataType == "varbinary" && text == "" {
			return "''", "", true
		}
		return quote(text), "0x" + strings.ToUpper(hex.EncodeToString([]byte(trimmed))), true
	case l.isYear:
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			text = strconv.FormatInt(n, 10)
			for len(text) < 4 {
				text = "0" + text
			}
		}
	}
	return quote(text), text, true
}
