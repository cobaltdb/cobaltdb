package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Declared types of result columns. The MySQL protocol declared every
// column by the Go types of its values, and dates and JSON are stored as
// text, so a DATETIME column reached clients as a string column: Node's
// mysql2 returned strings instead of Date objects, Connector/J's getObject
// a String instead of a Timestamp. A result column that is a plain
// reference to a table column now carries the column's declared type, and
// ColumnTypeHints reports it for temporal and JSON columns whose values
// all have that form.

// declaredResultTypes returns the declared type of each result column of
// stmt that names a table column ("" for others), or nil when the result
// columns cannot be matched to the select list.
func (db *DB) declaredResultTypes(stmt *query.SelectStmt, columns []string) []string {
	type source struct {
		name, alias string
		cols, types []string
	}
	var sources []source
	// unknown is set when a source's columns are not known (a derived
	// table): an unqualified name might be one of them, so only qualified
	// references get a type then.
	unknown := false
	var addTable func(ref *query.TableRef)
	addTable = func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if g := ref.JoinGroup; g != nil {
			// A parenthesized join: its tables keep their aliases.
			addTable(g.From)
			for _, j := range g.Joins {
				addTable(j.Table)
			}
			return
		}
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.Name == "" {
			unknown = true
			return
		}
		names, types, ok := db.catalog.DeclaredColumnTypes(ref.Name)
		if !ok {
			unknown = true
			return
		}
		sources = append(sources, source{name: ref.Name, alias: ref.Alias, cols: names, types: types})
	}
	addTable(stmt.From)
	for _, j := range stmt.Joins {
		addTable(j.Table)
	}
	if len(sources) == 0 {
		return nil
	}
	matches := func(s source, qualifier string) bool {
		return qualifier == "" || strings.EqualFold(qualifier, s.alias) || (s.alias == "" && strings.EqualFold(qualifier, s.name))
	}
	lookup := func(qualifier, column string) string {
		if qualifier == "" && unknown {
			return ""
		}
		found, typ := 0, ""
		for _, s := range sources {
			if !matches(s, qualifier) {
				continue
			}
			for i, c := range s.cols {
				if strings.EqualFold(c, column) {
					found++
					typ = s.types[i]
				}
			}
		}
		if found != 1 {
			return ""
		}
		return typ
	}

	var out []string
	for _, expr := range stmt.Columns {
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		switch e := expr.(type) {
		case *query.StarExpr:
			for _, s := range sources {
				if matches(s, e.Table) {
					out = append(out, s.types...)
				}
			}
		case *query.Identifier:
			out = append(out, lookup("", e.Name))
		case *query.QualifiedIdentifier:
			out = append(out, lookup(e.Table, e.Column))
		case *query.ColumnRef:
			if e.Column == "*" {
				return nil
			}
			out = append(out, lookup(e.Table, e.Column))
		default:
			out = append(out, "")
		}
	}
	if len(out) != len(columns) {
		return nil
	}
	return out
}

// declaredHint returns the type hint for a declared type that values are
// reported as (with its fractional-second precision, e.g. DATETIME(6)), or
// "" when values keep the hint of their Go type.
func declaredHint(sqlType string) string {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	switch hintBase(upper) {
	case "DATE", "JSON":
		return hintBase(upper)
	case "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "BINARY", "VARBINARY":
		// Binary strings: the protocol sends them with the binary
		// character set, so drivers return bytes instead of decoding
		// them as UTF-8, and mysqldump --hex-blob writes them as 0x...
		return "BLOB"
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		// Sent as NEWDECIMAL with the column's scale ("2.50"), as MySQL
		// does; clients and ORMs read DECIMAL as exact strings.
		p, s := int64(10), int64(0)
		if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open > 0 && end > open {
			parts := strings.Split(upper[open+1:end], ",")
			if n, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64); err == nil {
				p = n
			}
			if len(parts) > 1 {
				if n, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64); err == nil {
					s = n
				}
			}
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", p, s)
	case "DATETIME", "TIMESTAMP", "TIME":
		return upper
	case "TINYINT", "BOOL", "BOOLEAN", "SMALLINT", "MEDIUMINT", "INT", "INTEGER":
		// MySQL sends INT columns as LONG (and so on): with LONGLONG,
		// clients that read BIGINT as strings (mysql2's bigNumberStrings,
		// TypeORM's default) returned "20" for an INT column. Values keep
		// the engine's 64-bit range, so the hint applies only when every
		// value fits (valueFitsHint); UNSIGNED columns keep LONGLONG.
		if strings.Contains(upper, "UNSIGNED") {
			return ""
		}
		switch hintBase(upper) {
		case "TINYINT", "BOOL", "BOOLEAN":
			return "TINYINT"
		case "SMALLINT":
			return "SMALLINT"
		}
		return "INT"
	}
	return ""
}

// intHintRange is the range of the integer hints declaredHint returns.
var intHintRange = map[string][2]int64{
	"TINYINT":  {math.MinInt8, math.MaxInt8},
	"SMALLINT": {math.MinInt16, math.MaxInt16},
	"INT":      {math.MinInt32, math.MaxInt32},
}

// hintBase strips a type's parameters: DATETIME(6) -> DATETIME.
func hintBase(hint string) string {
	if i := strings.IndexAny(hint, "( "); i >= 0 {
		return hint[:i]
	}
	return hint
}

// valueFitsHint reports whether a non-NULL value has the form of hint.
func valueFitsHint(v interface{}, hint string) bool {
	hint = hintBase(hint)
	if r, ok := intHintRange[hint]; ok {
		switch x := v.(type) {
		case int64:
			return x >= r[0] && x <= r[1]
		case int:
			return int64(x) >= r[0] && int64(x) <= r[1]
		case bool:
			return true
		}
		return false
	}
	if hint == "BLOB" {
		switch v.(type) {
		case string, []byte, interface{ String() string }:
			return true
		}
		return false
	}
	if hint == "DECIMAL" {
		switch x := v.(type) {
		case int64, float64:
			return true
		case string:
			_, err := strconv.ParseFloat(x, 64)
			return err == nil
		}
		return false
	}
	if _, ok := v.(time.Time); ok {
		return hint != "TIME" && hint != "JSON"
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case interface{ String() string }: // catalog.StringBox from scans
		s = x.String()
	default:
		return false
	}
	switch hint {
	case "DATE":
		return isDateText(s)
	case "DATETIME", "TIMESTAMP":
		if isDateText(s) {
			return true
		}
		return len(s) >= 19 && isDateText(s[:10]) && (s[10] == ' ' || s[10] == 'T') && isClockText(s[11:])
	case "TIME":
		s = strings.TrimPrefix(s, "-")
		i := strings.IndexByte(s, ':')
		return i >= 1 && i <= 3 && allDigits(s[:i]) && isClockText("00"+s[i:])
	case "JSON":
		return json.Valid([]byte(s))
	}
	return false
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

// isDateText reports whether s is YYYY-MM-DD.
func isDateText(s string) bool {
	return len(s) == 10 && allDigits(s[:4]) && s[4] == '-' && allDigits(s[5:7]) && s[7] == '-' && allDigits(s[8:])
}

// isClockText reports whether s is HH:MM:SS with an optional fraction.
func isClockText(s string) bool {
	if len(s) < 8 || !allDigits(s[:2]) || s[2] != ':' || !allDigits(s[3:5]) || s[5] != ':' || !allDigits(s[6:8]) {
		return false
	}
	rest := s[8:]
	return rest == "" || (rest[0] == '.' && allDigits(rest[1:]))
}

// limitArgsAsIntegers returns args with a LIMIT or OFFSET placeholder's
// argument converted to an integer when it is an integer in text form.
// Drivers that send every parameter as a string (Node's mysql2 execute)
// failed with "LIMIT must be a non-negative integer". args is copied, not
// changed.
func limitArgsAsIntegers(stmt *query.SelectStmt, args []interface{}) []interface{} {
	copied := false
	for _, bound := range []query.Expression{stmt.Limit, stmt.Offset} {
		ph, ok := bound.(*query.PlaceholderExpr)
		if !ok || ph.Index < 0 || ph.Index >= len(args) {
			continue
		}
		text, ok := args[ph.Index].(string)
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
		if err != nil {
			continue
		}
		if !copied {
			args = append([]interface{}(nil), args...)
			copied = true
		}
		args[ph.Index] = n
	}
	return args
}

// PrepareColumns returns an empty result with the columns (and type hints)
// sql would return, for a MySQL COM_STMT_PREPARE, whose parameters are not
// known yet. The statement runs with NULL parameters and, for a SELECT,
// with LIMIT 0 and no OFFSET, so a table scan reads nothing. It used to run
// the query with NULL parameters as written: LIMIT ? failed ("LIMIT must
// be a non-negative integer", so every prepared paginated query failed)
// and WHERE id = ? scanned the whole table on every prepare.
func (db *DB) PrepareColumns(ctx context.Context, sql string, numParams int) (rows *Rows, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("internal error in PrepareColumns: %v", r)
			db.recordRecoveredPanic("PrepareColumns", r, debug.Stack())
		}
	}()
	args := make([]interface{}, numParams)
	ctx = context.WithValue(ctx, prepareProbeKey{}, true)
	runCtx, stmt, _, release, err := db.runStatement(ctx, "Query", sql, args...)
	if err != nil {
		return nil, err
	}
	defer release()
	if sel, ok := stmt.(*query.SelectStmt); ok && sel.Locking == nil {
		probe := *sel
		probe.Limit = &query.NumberLiteral{Value: 0, Raw: "0"}
		probe.Offset = nil
		stmt = &probe
	}
	return db.query(runCtx, sql, stmt, args)
}

// prepareProbeKey marks the context of a PrepareColumns probe: functions
// with side effects (GET_LOCK) are not run.
type prepareProbeKey struct{}

func isPrepareProbe(ctx context.Context) bool {
	v, _ := ctx.Value(prepareProbeKey{}).(bool)
	return v
}
