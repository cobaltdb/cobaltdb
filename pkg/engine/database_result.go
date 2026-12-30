package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// Result holds the result of a DML statement execution
type Result struct {
	// returning belongs to one upsert attempt. A retry gets fresh rows.
	returning    *Rows
	LastInsertID int64
	RowsAffected int64
	// For an UPDATE, RowsAffected counts matched rows and rowsChanged the
	// rows whose values changed (changedKnown); see ChangedRows.
	rowsChanged  int64
	changedKnown bool
	// upsert marks an INSERT ... ON DUPLICATE KEY UPDATE, whose
	// rowsChanged counts inserted rows, 2 per changed row and 0 per row
	// the update left as it was (RowsAffected counts such a row 1).
	upsert bool
	// explicitInsertID is the last AUTO_INCREMENT value an INSERT wrote
	// explicitly (or the updated row's, for ON DUPLICATE KEY UPDATE); see
	// OKInsertID.
	explicitInsertID int64
	// records and duplicates are MySQL's "Records: n  Duplicates: d" info
	// of a multi-row INSERT/REPLACE, INSERT ... SELECT, ALTER TABLE and
	// CREATE TABLE ... SELECT (hasInfo); see RecordsInfo.
	records, duplicates int64
	// ignoredUpdates counts the ON DUPLICATE KEY UPDATE updates an INSERT
	// IGNORE skipped (duplicates in MySQL's info).
	ignoredUpdates int64
	hasInfo        bool
	// message is another OK packet info text ("Statement prepared" for
	// an SQL PREPARE); see Message.
	message string
}

// Message is the OK packet info text of a statement MySQL answers with
// one other than the record or row counts ("Statement prepared").
func (r Result) Message() string { return r.message }

// RecordsInfo is the record count and duplicate count of MySQL's OK
// packet info ("Records: 2  Duplicates: 1  Warnings: 0"), ok false for a
// statement MySQL sends none for.
func (r Result) RecordsInfo() (records, duplicates int64, ok bool) {
	return r.records, r.duplicates, r.hasInfo
}

// OKInsertID is the insert id MySQL's OK packet carries (mysqli's
// insert_id, PDO's lastInsertId()): the first generated AUTO_INCREMENT
// value, else the last one the statement wrote explicitly. LastInsertID
// is what LAST_INSERT_ID() reports, generated values only.
func (r Result) OKInsertID() int64 {
	if r.LastInsertID > 0 {
		return r.LastInsertID
	}
	return r.explicitInsertID
}

// IsUpdate reports whether the result is an UPDATE's (it has a changed-row
// count).
func (r Result) IsUpdate() bool { return r.changedKnown }

// ChangedRows is the affected-row count MySQL reports to clients that do
// not set CLIENT_FOUND_ROWS: for an UPDATE the rows whose values changed
// (an UPDATE setting a column to its current value changes none),
// otherwise RowsAffected.
func (r Result) ChangedRows() int64 {
	if r.changedKnown || r.upsert {
		return r.rowsChanged
	}
	return r.RowsAffected
}

// Rows represents query results
type Rows struct {
	// affected is the row count a statement without a result set reports
	// through Query (SELECT ... INTO OUTFILE): the MySQL protocol's OK.
	affected  int64
	columns   []string
	declTypes []string // declared types of the result columns, when known
	// holderTypes are the column types of a prepare response where they
	// differ from declTypes (windowValueHolderType), or "".
	holderTypes []string
	// setOpLeaves are a set operation result's branches' column types in
	// statement order (setOpDeclTypes folds them as MySQL does).
	setOpLeaves [][]string
	nullItems   []bool // columns of bare NULL select items: MySQL's NULL type (#89)
	// lengths are MySQL's display lengths of a SELECT's truth-valued
	// items (a = b is LONGLONG of length 1), 0 for the others.
	lengths []int
	// displayLengths are MySQL's display lengths of other integer items
	// (v + 1 is 12, COUNT(*) 21), which only the wire metadata carries
	// (ColumnWireTypeHints).
	displayLengths []int
	origins        []ColumnOrigin // base-table columns the result columns read (resultColumnOrigins)
	// originsFn computes origins on the first ColumnOrigins call: only the
	// MySQL protocol and CREATE TABLE ... SELECT read them, and working
	// them out was 7% of a point SELECT.
	originsFn func() []ColumnOrigin
	// prepareProbe marks the Rows of a PrepareColumns probe: MySQL's
	// prepare metadata is the statement's before it plans a temporary
	// table (MAX(date_col) of a grouped query is a utf8mb4 string item).
	prepareProbe bool
	rows         [][]interface{}
	pos          int
	closed       bool
	// call marks the result of a CALL; more holds the result sets of its
	// procedure's later SELECTs (NextResultSet).
	call bool
	more []*Rows
	// streamed: the rows went to a RowStreamer as they were read
	// (row_stream.go); count is how many.
	streamed bool
	count    int64
	err      error
}

// Err returns any error encountered during iteration (mirrors database/sql.Rows.Err).
func (r *Rows) Err() error {
	if r == nil {
		return nil
	}
	return r.err
}

// Streamed reports whether the result's rows were sent to the query's
// RowStreamer (WithRowStreamer) instead of being held: such a Rows has no
// rows to read.
func (r *Rows) Streamed() bool { return r != nil && r.streamed }

// rowCount is the number of rows the result returned.
func (r *Rows) rowCount() int64 {
	if r.streamed {
		return r.count
	}
	return int64(len(r.rows))
}

// FromCall reports whether r is the result of a CALL statement, which
// MySQL ends with an OK packet after its result sets.
func (r *Rows) FromCall() bool { return r != nil && r.call }

// NextResultSet returns the result set after this one of a CALL whose
// procedure ran several SELECTs (in order), or nil.
func (r *Rows) NextResultSet() *Rows {
	if r == nil || len(r.more) == 0 {
		return nil
	}
	next := r.more[0]
	next.more = r.more[1:]
	next.call = true
	return next
}

// NewRows returns an in-memory result set, for protocol adapters and tests
// that need to send a result the engine did not produce (for example a
// zero-column result, which no valid query yields).
func NewRows(columns []string, rows [][]interface{}) *Rows {
	return &Rows{columns: columns, rows: rows}
}

// Next advances to the next row

func (r *Rows) Next() bool {
	if r == nil || r.closed {
		return false
	}
	r.pos++
	return r.pos <= len(r.rows)
}

// Scan copies column values into dest

func (r *Rows) Scan(dest ...interface{}) error {
	if r == nil {
		return errors.New("rows is nil")
	}
	if r.closed {
		return errors.New("rows are closed")
	}
	if r.pos == 0 || r.pos > len(r.rows) {
		return errors.New("no current row")
	}

	row := r.rows[r.pos-1]
	if len(dest) != len(row) {
		return errors.New("column count mismatch")
	}

	for i, d := range dest {
		if d == nil || (reflect.ValueOf(d).Kind() == reflect.Pointer && reflect.ValueOf(d).IsNil()) {
			return errors.New("scan destination is nil")
		}
		if di, ok := d.(*interface{}); ok {
			*di = cloneScannedValue(row[i])
			continue
		}
		if err := scanValue(row[i], d); err != nil {
			return err
		}
	}

	return nil
}

// Columns returns the column names

func (r *Rows) Columns() []string {
	if r == nil || r.closed || r.columns == nil {
		return nil
	}
	columns := make([]string, len(r.columns))
	copy(columns, r.columns)
	return columns
}

// ColumnTypeHints returns coarse SQL type names inferred from the non-NULL
// values of every row: one type that represents all of them. The MySQL
// protocol declares result columns with these types, and it used to take
// the FIRST non-NULL value's type, so a later value of another type was
// mangled — the binary protocol sent CASE ... THEN 1 ELSE 2.5 END's 2.5 as
// 2 and 'x' as 0, and clients rejected text-protocol values that did not
// parse as the declared integer.
// JSONStringColumns reports the columns that are JSON extractions
// (col->'$.k', JSON_EXTRACT), whose string values are JSON strings: the
// MySQL protocol sends them quoted ("v"), as MySQL does.
func (r *Rows) JSONStringColumns() []bool {
	if r == nil {
		return nil
	}
	var out []bool
	for i, t := range r.declTypes {
		if t == jsonExtractDecl {
			if out == nil {
				out = make([]bool, len(r.declTypes))
			}
			out[i] = true
		}
	}
	return out
}

func (r *Rows) ColumnTypeHints() []string {
	hints, _ := r.ColumnTypeHintsDeclared()
	return hints
}

// ColumnWireTypeHints is ColumnTypeHints with the display lengths MySQL
// gives integer expressions written into their hints (v + 1 is
// BIGINT(12), LENGTH(s) BIGINT(10) UNSIGNED), for the MySQL protocol's
// column definitions; the type's own length is left unmarked.
func (r *Rows) ColumnWireTypeHints() []string {
	hints := r.ColumnTypeHints()
	if r != nil && r.setOpLeaves != nil {
		for i, h := range hints {
			if n, ok := setOpTextChars(h, r.setOpLeaves, i); ok {
				// A set operation's TEXT column goes out with its
				// branches' longest length in characters, as MySQL's
				// temporary table field has it: TEXT UNION TEXT is
				// 65,535 characters (1,048,560 bytes in utf8mb4 results),
				// not a MEDIUMTEXT's 16,777,215.
				hints[i] = "LONGTEXT(" + strconv.Itoa(n) + ")"
				if r.prepareProbe && setOpLongTextLeaf(r.setOpLeaves, i) {
					// A string function's result past a TEXT's 65,535
					// bytes is a MEDIUM_BLOB, which MySQL's type holder
					// keeps in a prepare (TEXT UNION UPPER(t) is 250).
					hints[i] = "MEDIUMTEXTHOLDER(" + strconv.Itoa(n) + ")"
				}
			}
		}
	}
	if r != nil && r.prepareProbe && r.setOpLeaves != nil {
		for i, h := range hints {
			// A set operation's ENUM/SET column (beside NULLs) is MySQL's
			// type holder of that type in a prepare (247/248).
			if strings.HasPrefix(h, "ENUM(") || strings.HasPrefix(h, "SET(") {
				base, rest, _ := strings.Cut(h, "(")
				hints[i] = base + "HOLDER(" + rest
			}
		}
	}
	if r != nil && r.prepareProbe {
		for i, h := range r.holderTypes {
			if h != "" && i < len(hints) {
				hints[i] = h
			}
		}
	}
	for i, n := range r.displayLengths {
		if n <= 0 || i >= len(hints) || r.prepareProbe && i < len(r.holderTypes) && r.holderTypes[i] != "" {
			continue
		}
		base, rest, _ := strings.Cut(hints[i], " ")
		own := map[string]int{"BIGINT": 20, "INT": 11, "MEDIUMINT": 9, "SMALLINT": 6, "TINYINT": 4}[base]
		if own == 0 || (rest != "" && rest != "UNSIGNED") {
			continue
		}
		if rest == "UNSIGNED" && base != "BIGINT" {
			own--
		}
		if n != own {
			hints[i] = strings.TrimSpace(base + "(" + strconv.Itoa(n) + ") " + rest)
		}
	}
	return hints
}

// ColumnTypeHintsDeclared is ColumnTypeHints with, per column, whether its
// hint comes from the column's declared type, so that every value the
// column can hold has it, rather than from the values at hand (a streamed
// result is typed by its first rows; binary rows must fit their types).
func (r *Rows) ColumnTypeHintsDeclared() ([]string, []bool) {
	if r == nil || r.closed || len(r.columns) == 0 {
		return nil, nil
	}
	hints := make([]string, len(r.columns))
	declared := make([]bool, len(r.columns))
	for _, row := range r.rows {
		for i, val := range row {
			if i >= len(hints) || hints[i] == "TEXT" {
				continue
			}
			hints[i] = unifyTypeHints(hints[i], rowValueTypeHint(val))
		}
	}
	// A temporal or JSON column whose values all have that form is
	// reported with its declared type (see result_types.go).
	for i := range hints {
		if i >= len(r.declTypes) {
			break
		}
		if isTemporalDecl(r.declTypes[i]) {
			if h := temporalHint(r.rows, i); h != "" {
				hints[i], declared[i] = h, true
			} else if s := temporalDeclStatic(r.declTypes[i]); s != "" && !columnHasValue(r.rows, i) {
				hints[i], declared[i] = s, true // no values (a prepare probe): MySQL's type for the expression
			}
			continue
		}
		h := declaredHint(r.declTypes[i])
		if h == "" {
			continue
		}
		fits := true
		for _, row := range r.rows {
			if i < len(row) && row[i] != nil && !valueFitsHint(row[i], h) {
				fits = false
				break
			}
		}
		if fits {
			hints[i], declared[i] = h, true
		}
	}
	for i, n := range r.lengths {
		if n > 0 && i < len(hints) && hints[i] == "BIGINT" {
			hints[i] = "BIGINT(" + strconv.Itoa(n) + ")"
		}
	}
	// A bare NULL select item is MySQL's NULL column type, with or
	// without rows (it was VARCHAR: no declared type, no value).
	for i, isNull := range r.nullItems {
		if isNull && i < len(hints) && !columnHasValue(r.rows, i) {
			hints[i], declared[i] = "NULL", true
		}
	}
	return hints, declared
}

// unifyTypeHints returns a type hint that can carry values of both hints:
// integers widen to BIGINT, integers and floats to DOUBLE, and anything
// else that differs to TEXT.
func unifyTypeHints(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "" || a == b:
		return a
	}
	rank := func(h string) int {
		switch h {
		case "BOOLEAN":
			return 1
		case "INTEGER":
			return 2
		case "BIGINT", "BIGINT UNSIGNED":
			return 3
		case "REAL":
			return 4
		case "DOUBLE":
			return 5
		}
		return 0
	}
	ra, rb := rank(a), rank(b)
	switch {
	case ra == 0 || rb == 0:
		return "TEXT"
	case ra >= 4 || rb >= 4:
		return "DOUBLE"
	case a == "BIGINT UNSIGNED" || b == "BIGINT UNSIGNED":
		return "TEXT" // signed and past-2^63 values: text keeps both exact
	default:
		return "BIGINT"
	}
}

func rowValueTypeHint(val interface{}) string {
	switch val.(type) {
	case nil:
		return ""
	case bool:
		// Comparisons and other predicates: MySQL declares them BIGINT
		// (a TINYINT(1) reads as a boolean in Connector/J; BOOLEAN
		// columns hold 1/0 and are typed by their declaration).
		return "BIGINT"
	case int, int8, int16, int32, uint, uint8, uint16, uint32:
		return "INTEGER"
	case int64:
		return "BIGINT"
	case uint64:
		return "BIGINT UNSIGNED" // past 2^63: the UNSIGNED flag keeps it positive
	case float32:
		return "REAL"
	case float64:
		return "DOUBLE"
	case []byte:
		return "BLOB"
	case time.Time:
		return "DATETIME"
	default:
		return "TEXT"
	}
}

// Close closes the rows

func (r *Rows) Close() error {
	if r == nil || r.closed {
		return nil
	}
	r.closed = true
	r.columns = nil
	r.rows = nil
	r.pos = 0
	return nil
}

// Row represents a single row result
type Row struct {
	rows *Rows
	err  error
}

// Scan copies column values into dest

func (r *Row) Scan(dest ...interface{}) error {
	if r.err != nil {
		return r.err
	}
	if r.rows == nil {
		return errors.New("no row available")
	}
	defer r.rows.Close()
	return r.rows.Scan(dest...)
}

// scanValue scans a value into a destination

// float64FitsInt64 reports whether f converts to int64 without Go's
// implementation-defined out-of-range behavior. 2^63 is exactly representable
// in float64 (MaxInt64 is not), so f must be strictly below 2^63 and at or
// above -2^63; NaN (the only value unequal to itself) fits nowhere.
// database/sql's convertAssign errors on such conversions rather than
// returning a garbage value.
func float64FitsInt64(f float64) bool {
	return f == f && f >= -9223372036854775808.0 && f < 9223372036854775808.0
}

type sqlScanner interface {
	Scan(src interface{}) error
}

func scanValue(src interface{}, dest interface{}) error {
	if sc, ok := dest.(sqlScanner); ok {
		if src == nil {
			return sc.Scan(nil)
		}
		return sc.Scan(cloneScannedValue(src))
	}
	switch dest.(type) {
	case *int, *int32, *int64, *uint64, *float32, *float64, *bool:
		switch value := src.(type) {
		case []byte:
			src = string(value)
		case query.Decimal:
			src = string(value)
		case int8, int16, int32:
			src = reflect.ValueOf(value).Int()
		case uint, uint8, uint16, uint32, uint64:
			u := reflect.ValueOf(value).Uint()
			switch dest.(type) {
			case *uint64:
				src = u
			case *float32, *float64:
				src = float64(u)
			case *bool:
				src = u != 0
			default:
				if u <= math.MaxInt64 {
					src = int64(u)
				}
			}
		case float32:
			src = float64(value)
		}
	}
	// database/sql convertAssign: a NULL source scans into any pointer
	// destination as its zero value (nil for *interface{}/ *[]byte), never
	// an error — a silent no-op would leave the destination holding the
	// previous row's value.
	if src == nil {
		switch d := dest.(type) {
		case *interface{}:
			*d = nil
			return nil
		case *[]byte:
			*d = nil
			return nil
		case *string:
			*d = ""
			return nil
		case *int64:
			*d = 0
			return nil
		case *int32:
			*d = 0
			return nil
		case *int:
			*d = 0
			return nil
		case *uint64:
			*d = 0
			return nil
		case *float64:
			*d = 0
			return nil
		case *float32:
			*d = 0
			return nil
		case *bool:
			*d = false
			return nil
		}
	}
	switch d := dest.(type) {
	case *interface{}:
		*d = cloneScannedValue(src)
	case *string:
		switch v := src.(type) {
		case string:
			*d = v
		case *string:
			if v != nil {
				*d = *v
			} else {
				*d = ""
			}
		case catalog.StringBox:
			*d = v.String()
		case []byte:
			*d = string(v)
		case int64:
			*d = strconv.FormatInt(v, 10)
		case int:
			*d = strconv.Itoa(v)
		case float64:
			*d = strconv.FormatFloat(v, 'f', -1, 64)
		case bool:
			if v {
				*d = "true"
			} else {
				*d = "false"
			}
		default:
			*d = catalog.ValueToStringKey(v)
		}
	case *int:
		if v, ok := src.(int); ok {
			*d = v
			return nil
		}
		v, ok := src.(int64)
		if !ok {
			// Try float — in range only (int is 64-bit on the supported platforms):
			// an out-of-range or NaN float converts to implementation-defined
			// garbage, where database/sql's convertAssign errors instead.
			if f, ok := src.(float64); ok {
				if !float64FitsInt64(f) {
					return fmt.Errorf("cannot scan %T into int: value out of range", src)
				}
				*d = int(f)
				return nil
			}
			// Try string
			if s, ok := src.(string); ok {
				if i, err := strconv.ParseInt(s, 10, 64); err == nil {
					*d = int(i)
					return nil
				}
			}
			// Try *string
			if ps, ok := src.(*string); ok && ps != nil {
				if i, err := strconv.ParseInt(*ps, 10, 64); err == nil {
					*d = int(i)
					return nil
				}
			}
			// Try StringBox
			if sb, ok := src.(catalog.StringBox); ok {
				if i, err := strconv.ParseInt(sb.String(), 10, 64); err == nil {
					*d = int(i)
					return nil
				}
			}
			return fmt.Errorf("cannot scan %T into int", src)
		}
		*d = int(v)
	case *int64:
		v, ok := src.(int64)
		if !ok {
			if f, ok := src.(float64); ok {
				if !float64FitsInt64(f) {
					return fmt.Errorf("cannot scan %T into int64: value out of range", src)
				}
				*d = int64(f)
				return nil
			}
			if i, ok := src.(int); ok {
				*d = int64(i)
				return nil
			}
			if s, ok := src.(string); ok {
				if i, err := strconv.ParseInt(s, 10, 64); err == nil {
					*d = i
					return nil
				}
			}
			if ps, ok := src.(*string); ok && ps != nil {
				if i, err := strconv.ParseInt(*ps, 10, 64); err == nil {
					*d = i
					return nil
				}
			}
			// Try StringBox
			if sb, ok := src.(catalog.StringBox); ok {
				if i, err := strconv.ParseInt(sb.String(), 10, 64); err == nil {
					*d = i
					return nil
				}
			}
			return fmt.Errorf("cannot scan %T into int64", src)
		}
		*d = v
	case *float64:
		v, ok := src.(float64)
		if !ok {
			// Try integer sources — database/sql converts them (losslessly within
			// float64 precision), matching convertAssign's explicit int64 case.
			if i, ok := src.(int64); ok {
				*d = float64(i)
				return nil
			}
			if i, ok := src.(int); ok {
				*d = float64(i)
				return nil
			}
			if s, ok := src.(string); ok {
				if f, err := strconv.ParseFloat(s, 64); err == nil {
					*d = f
					return nil
				}
			}
			if ps, ok := src.(*string); ok && ps != nil {
				if f, err := strconv.ParseFloat(*ps, 64); err == nil {
					*d = f
					return nil
				}
			}
			if sb, ok := src.(catalog.StringBox); ok {
				if f, err := strconv.ParseFloat(sb.String(), 64); err == nil {
					*d = f
					return nil
				}
			}
			return fmt.Errorf("cannot scan %T into float64", src)
		}
		*d = v
	case *bool:
		v, ok := src.(bool)
		if !ok {
			if s, ok := src.(string); ok {
				if b, err := strconv.ParseBool(s); err == nil {
					*d = b
					return nil
				}
			}
			if ps, ok := src.(*string); ok && ps != nil {
				if b, err := strconv.ParseBool(*ps); err == nil {
					*d = b
					return nil
				}
			}
			if sb, ok := src.(catalog.StringBox); ok {
				if b, err := strconv.ParseBool(sb.String()); err == nil {
					*d = b
					return nil
				}
			}
			// BOOLEAN columns hold 1/0 (MySQL's TINYINT(1)).
			switch n := src.(type) {
			case int:
				*d = n != 0
				return nil
			case int64:
				*d = n != 0
				return nil
			case float64:
				*d = n != 0
				return nil
			}
			return fmt.Errorf("cannot scan %T into bool", src)
		}
		*d = v
	case *[]byte:
		// database/sql's asBytes contract: []byte is the raw rendering of any
		// scalar value — the TEXT columns (stored as StringBox) scanned into
		// []byte, string literals, and the numerics as their string bytes.
		switch v := src.(type) {
		case []byte:
			*d = cloneScannedValue(v).([]byte)
			return nil
		case catalog.StringBox:
			*d = []byte(v.String())
			return nil
		case string:
			*d = []byte(v)
			return nil
		case *string:
			if v != nil {
				*d = []byte(*v)
				return nil
			}
		case query.Decimal:
			*d = []byte(v)
			return nil
		case int8, int16, int32, uint, uint8, uint16, uint32, uint64, float32:
			*d = []byte(fmt.Sprint(v))
			return nil
		case int64:
			*d = []byte(strconv.FormatInt(v, 10))
			return nil
		case int:
			*d = []byte(strconv.Itoa(v))
			return nil
		case float64:
			*d = []byte(strconv.FormatFloat(v, 'f', -1, 64))
			return nil
		case bool:
			if v {
				*d = []byte("true")
			} else {
				*d = []byte("false")
			}
			return nil
		}
		return fmt.Errorf("cannot scan %T into []byte", src)
	case *int32:
		var tmp int64
		if err := scanValue(src, &tmp); err != nil {
			return fmt.Errorf("cannot scan %T into int32: %w", src, err)
		}
		if tmp < math.MinInt32 || tmp > math.MaxInt32 {
			return fmt.Errorf("value %d overflows int32", tmp)
		}
		*d = int32(tmp)
	case *uint64:
		switch v := src.(type) {
		case uint64:
			*d = v
		case int64:
			if v < 0 {
				return fmt.Errorf("cannot scan negative int64 %d into uint64", v)
			}
			*d = uint64(v)
		case int:
			if v < 0 {
				return fmt.Errorf("cannot scan negative int %d into uint64", v)
			}
			*d = uint64(v)
		case *string:
			if v == nil {
				return fmt.Errorf("cannot scan nil *string into uint64")
			}
			return scanValue(*v, d)
		case string:
			u, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return fmt.Errorf("cannot scan string %q into uint64: %w", v, err)
			}
			*d = u
		default:
			return fmt.Errorf("cannot scan %T into uint64", src)
		}
	case *float32:
		var tmp float64
		if err := scanValue(src, &tmp); err != nil {
			return fmt.Errorf("cannot scan %T into float32: %w", src, err)
		}
		converted := float32(tmp)
		if math.IsInf(float64(converted), 0) && !math.IsInf(tmp, 0) {
			return fmt.Errorf("value %v overflows float32", tmp)
		}
		*d = converted
	default:
		return fmt.Errorf("unsupported scan destination: %T", dest)
	}
	return nil
}

func cloneScannedValue(value interface{}) interface{} {
	switch typed := value.(type) {
	case catalog.StringBox:
		return typed.String()
	case *string:
		if typed == nil {
			return nil
		}
		return *typed
	case []int, []int8, []int16, []int32, []int64, []uint, []uint16, []uint32, []uint64, []float32, []bool:
		rv := reflect.ValueOf(value)
		if rv.IsNil() {
			return value
		}
		cloned := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		reflect.Copy(cloned, rv)
		return cloned.Interface()
	case []byte:
		if typed == nil {
			return []byte(nil)
		}
		cloned := make([]byte, len(typed))
		copy(cloned, typed)
		return cloned
	case []interface{}:
		if typed == nil {
			return []interface{}(nil)
		}
		cloned := make([]interface{}, len(typed))
		for i, nested := range typed {
			cloned[i] = cloneScannedValue(nested)
		}
		return cloned
	case []string:
		if typed == nil {
			return []string(nil)
		}
		cloned := make([]string, len(typed))
		copy(cloned, typed)
		return cloned
	case []float64:
		if typed == nil {
			return []float64(nil)
		}
		cloned := make([]float64, len(typed))
		copy(cloned, typed)
		return cloned
	case map[string]interface{}:
		if typed == nil {
			return map[string]interface{}(nil)
		}
		cloned := make(map[string]interface{}, len(typed))
		for key, nested := range typed {
			cloned[key] = cloneScannedValue(nested)
		}
		return cloned
	case map[string]string:
		if typed == nil {
			return map[string]string(nil)
		}
		cloned := make(map[string]string, len(typed))
		for key, nested := range typed {
			cloned[key] = nested
		}
		return cloned
	default:
		return typed
	}
}

func acquireTx(db *DB, txn *txn.Transaction) *Tx {
	return &Tx{db: db, txn: txn}
}

func releaseTx(tx *Tx) {
	if tx == nil {
		return
	}
	defer func() {
		tx.db = nil
		tx.txn = nil
	}()
	defer tx.db.releaseConnection()
	if tx.txn != nil {
		tx.txn.Recycle()
	}
}

// Tx represents a database transaction
type Tx struct {
	db   *DB
	txn  *txn.Transaction
	done atomic.Bool // prevents double commit/rollback and double connection release
}

// Exec executes a statement within the transaction

func (tx *Tx) Exec(ctx context.Context, sql string, args ...interface{}) (Result, error) {
	if tx.done.Load() {
		return Result{}, errors.New("transaction already completed")
	}

	if tx.db.closed.Load() {
		return Result{}, ErrDatabaseClosed
	}

	// Parse the statement
	stmt, err := tx.db.getPreparedStatement(sql, args...)
	if err != nil {
		return Result{}, fmt.Errorf("parse error: %w", err)
	}
	if err := tx.checkReadOnly(stmt); err != nil {
		return Result{}, err
	}
	if err := tx.bindToCurrentGoroutine(); err != nil {
		return Result{}, err
	}

	// SQL transaction control runs through the normal statement path. Only
	// retire the Go handle if the transaction actually ended: ROLLBACK TO
	// and a canceled COMMIT can both leave it active.
	switch stmt.(type) {
	case *query.CommitStmt, *query.RollbackStmt:
		defer func() {
			if !tx.db.catalog.IsTransactionActive() && tx.done.CompareAndSwap(false, true) {
				releaseTx(tx)
			}
		}()
	}
	return tx.db.executeInTransaction(ctx, sql, stmt, args)
}

// QueryRow executes a query within the transaction and returns at most one row.
func (tx *Tx) QueryRow(ctx context.Context, sql string, args ...interface{}) *Row {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return &Row{err: err}
	}
	if !rows.Next() {
		if err := rows.Close(); err != nil {
			return &Row{err: err}
		}
		return &Row{err: ErrNoRows}
	}
	return &Row{rows: rows}
}

// Park detaches this transaction from the calling goroutine so other
// transactions or autocommit statements may run on the same goroutine.
// Subsequent Tx.Exec, Tx.Query, Tx.Commit, or Tx.Rollback calls automatically
// rebind it via bindToCurrentGoroutine.
func (tx *Tx) Park() {
	if tx == nil || tx.txn == nil || tx.db == nil || tx.db.catalog == nil {
		return
	}
	if tx.db.catalog.CurrentTransactionID() == tx.txn.ID {
		_, _ = tx.db.catalog.ParkTransaction()
	}
}

// bindToCurrentGoroutine moves this transaction's catalog state to the
// calling goroutine. The catalog tracks the active transaction per goroutine,
// so without it a Tx used from a goroutine other than the one that began it
// executed outside the transaction (and survived Rollback).
func (tx *Tx) bindToCurrentGoroutine() error {
	if tx.txn == nil {
		return nil
	}
	bound, err := tx.db.catalog.BindTransactionToCurrentGoroutine(tx.txn.ID)
	if err != nil {
		return fmt.Errorf("transaction %d: %w", tx.txn.ID, err)
	}
	if !bound {
		// The catalog transaction ended without Commit or Rollback: it lost
		// a deadlock (catalog.ErrDeadlock rolls the victim back). Running
		// the statement anyway ran it outside any transaction, as an
		// autocommit statement.
		return fmt.Errorf("transaction %d: %w", tx.txn.ID, ErrTxRolledBack)
	}
	return nil
}

// ErrTxRolledBack is returned by a Tx whose transaction was rolled back by
// the engine (it lost a deadlock); Rollback still succeeds.
var ErrTxRolledBack = errors.New("transaction was rolled back (deadlock); start a new one")

// checkReadOnly refuses statements a read-only transaction must not run. The
// commit-time check only inspects the row write set, so DDL (DROP TABLE),
// VACUUM or a procedure call used to execute — and commit — unchecked.
func (tx *Tx) checkReadOnly(stmt query.Statement) error {
	if tx.txn == nil || !tx.txn.ReadOnly || readOnlyTxnAllows(stmt) {
		return nil
	}
	return fmt.Errorf("%w: %T", txn.ErrReadOnlyTxn, stmt)
}

// readOnlyTxnAllows reports whether stmt is permitted in a read-only
// transaction: queries, metadata inspection and transaction control.
func readOnlyTxnAllows(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE, *query.CallProcedureStmt, *query.DoStmt,
		*query.DescribeStmt, *query.ShowColumnsStmt, *query.ShowCreateTableStmt,
		*query.ShowDatabasesStmt, *query.ShowIndexStmt, *query.ShowTablesStmt, *query.ShowInfoStmt,
		*query.SetVarStmt, *query.UseStmt, *query.LockTablesStmt,
		*query.BeginStmt, *query.CommitStmt, *query.RollbackStmt,
		*query.SavepointStmt, *query.ReleaseSavepointStmt:
		return true
	case *query.ExplainStmt:
		return readOnlyTxnAllows(s.Statement)
	case *query.TableMaintenanceStmt:
		return s.Op == "CHECK" || s.Op == "CHECKSUM"
	}
	return false
}

// Query executes a query within the transaction.
// Changes made within this transaction are visible to subsequent queries.
// Uses the same internal execution path as Tx.Exec to ensure transaction isolation.

func (tx *Tx) Query(ctx context.Context, sql string, args ...interface{}) (*Rows, error) {
	if tx.done.Load() {
		return nil, errors.New("transaction already completed")
	}

	if tx.db.closed.Load() {
		return nil, ErrDatabaseClosed
	}

	stmt, err := tx.db.getPreparedStatement(sql, args...)
	if err != nil {
		return nil, fmt.Errorf("parse error: %w", err)
	}
	if err := tx.checkReadOnly(stmt); err != nil {
		return nil, err
	}
	if err := tx.bindToCurrentGoroutine(); err != nil {
		return nil, err
	}

	return tx.db.query(ctx, sql, stmt, args)
}

// bindForCompletion handles the terminal Commit and Rollback calls. If the
// caller already owns another transaction, the handle still closes. Abort
// its catalog state before recycling the manager, preserving the caller.
func (tx *Tx) bindForCompletion() (err error) {
	err = tx.bindToCurrentGoroutine()
	if !errors.Is(err, catalog.ErrGoroutineHasTransaction) {
		return err
	}
	c := tx.db.catalog
	owner, parkErr := c.ParkTransaction()
	if parkErr != nil {
		return errors.Join(err, parkErr)
	}
	defer func() {
		if found, restoreErr := c.UnparkTransaction(owner); restoreErr != nil {
			err = errors.Join(err, restoreErr)
		} else if !found {
			err = errors.Join(err, fmt.Errorf("cannot restore transaction %d", owner))
		}
	}()
	if bound, bindErr := c.BindTransactionToCurrentGoroutine(tx.txn.ID); bindErr != nil {
		return errors.Join(err, bindErr)
	} else if bound {
		if rollbackErr := tx.db.rollbackExplicitTransaction(); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
	}
	return err
}

// Commit commits the transaction.
func (tx *Tx) Commit() error {
	if !tx.done.CompareAndSwap(false, true) {
		return errors.New("transaction already completed")
	}
	defer releaseTx(tx)

	// Hold the replication capture lock across commit+entry-append so a
	// concurrent replication snapshot cannot observe the committed data
	// without the corresponding replication entries. The sync-mode ACK wait
	// runs after all locks are released. Lock order: replCaptureMu -> flushMu.
	if err := tx.bindForCompletion(); err != nil {
		return err
	}
	// Wait for other sessions' table locks on the tables it writes.
	if tx.db.tableLocks != nil {
		_, exitWrite, err := tx.db.enterTableWrite(context.Background(), &query.CommitStmt{})
		if err != nil {
			_ = tx.db.catalog.RollbackTransaction()
			return err
		}
		defer exitWrite()
	}
	var durable func() error // waited after replOrderMu is released
	needWait, err := func() (bool, error) {
		// Commit + replication append are one ordered unit (see replOrderMu).
		if tx.db.replicationMasterManager() != nil {
			tx.db.replOrderMu.Lock()
			defer tx.db.replOrderMu.Unlock()
		}
		tx.db.replCaptureMu.RLock()
		defer tx.db.replCaptureMu.RUnlock()

		// Concurrent explicit transactions apply buffered writes inside
		// CommitTransaction, which serializes on per-tree mutexes.
		// B-tree flushing is deferred to checkpoint/close; the B-tree
		// self-flushes before eviction when memory pressure requires it.
		tx.db.flushMu.RLock()
		defer tx.db.flushMu.RUnlock()

		// Commit in catalog (conflict detection, WAL write, apply buffered
		// writes); a master waits for durability after shipping it.
		var err error
		if tx.db.replicationMasterManager() != nil {
			durable, err = tx.db.catalog.CommitTransactionDeferred()
		} else {
			err = tx.db.catalog.CommitTransaction()
		}
		if err != nil {
			// A commit applied but not made durable has finished; only a
			// commit that failed before applying leaves state to discard.
			if tx.db.catalog.IsTransactionActive() {
				_ = tx.db.catalog.RollbackTransaction()
			}
			if tx.txn != nil {
				tx.db.txnSchemaDDL.Delete(tx.txn.ID)
			}
			tx.db.replTxnDiscard(tx.txn.ID)
			return false, fmt.Errorf("commit transaction failed: %w", err)
		}

		if tx.txn.State != txn.TxnCommitted {
			if err := tx.txn.Commit(); err != nil {
				return false, err
			}
		}

		return tx.db.replTxnFlush(tx.txn.ID)
	}()
	if durable != nil {
		if derr := durable(); derr != nil && err == nil {
			err = fmt.Errorf("commit transaction failed: %w", derr)
		}
	}
	if err != nil {
		if tx.txn != nil {
			tx.db.txnSchemaDDL.Delete(tx.txn.ID)
		}
		return err
	}
	if tx.txn != nil {
		if _, hasDDL := tx.db.txnSchemaDDL.LoadAndDelete(tx.txn.ID); hasDDL {
			if ferr := tx.db.persistSchema(); ferr != nil {
				return fmt.Errorf("persist schema: %w", ferr)
			}
		}
	}

	if needWait {
		if mgr := tx.db.replicationMasterManager(); mgr != nil {
			return tx.db.replicationSyncWait(mgr)
		}
	}
	return nil
}

// Rollback rolls back the transaction
func (tx *Tx) Rollback() error {
	if !tx.done.CompareAndSwap(false, true) {
		return errors.New("transaction already completed")
	}
	defer releaseTx(tx)

	if err := tx.bindForCompletion(); err != nil {
		if errors.Is(err, ErrTxRolledBack) {
			if tx.txn != nil {
				tx.db.txnSchemaDDL.Delete(tx.txn.ID)
			}
			tx.db.replTxnDiscard(tx.txn.ID)
			return nil
		}
		return err
	}
	if tx.txn != nil {
		tx.db.txnSchemaDDL.Delete(tx.txn.ID)
	}
	tx.db.replTxnDiscard(tx.txn.ID)

	if err := tx.db.catalog.RollbackTransaction(); err != nil {
		return fmt.Errorf("rollback transaction failed: %w", err)
	}
	if tx.db.metrics != nil {
		tx.db.metrics.RecordTransaction(false)
	}
	return tx.txn.Rollback()
}

// GetMetrics returns a snapshot of all database metrics as JSON

func (db *DB) GetMetrics() ([]byte, error) {
	if db.metrics == nil {
		return nil, fmt.Errorf("metrics not enabled")
	}
	return db.metrics.SnapshotJSON()
}

// AffectedRows is the row count of a column-less result (SELECT ... INTO
// OUTFILE writes its rows to a file and reports how many).
func (r *Rows) AffectedRows() int64 {
	if r == nil {
		return 0
	}
	return r.affected
}

// columnHasValue reports a non-NULL value in column i of rows.
func columnHasValue(rows [][]interface{}, i int) bool {
	for _, row := range rows {
		if i < len(row) && row[i] != nil {
			return true
		}
	}
	return false
}

// setOpTextChars is the length in characters of a set operation column
// hinted h, a TEXT type, from its leaves' declared types: the longest of
// their character and text types (TINYTEXT 255, TEXT 65,535, a string
// function's LONGTEXT(n) n). ok is false for other columns, for a leaf of
// another kind, and past what a LONGTEXT(n) hint can carry.
func setOpTextChars(h string, leaves [][]string, i int) (int, bool) {
	switch strings.ToUpper(h) {
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "DECLTEXT":
	default:
		return 0, false
	}
	chars := int64(0)
	for _, leaf := range leaves {
		if i >= len(leaf) || leaf[i] == "" || leaf[i] == setOpNullLeaf {
			continue
		}
		k, n, _ := setOpTypeParts(leaf[i])
		switch k {
		case "TEXT", "CHAR", "VARCHAR", "ENUM":
		default:
			return 0, false
		}
		chars = max(chars, int64(n))
	}
	if chars <= 0 || chars >= 1<<30 {
		return 0, false
	}
	return int(chars), true
}

// setOpLongTextLeaf reports a leaf whose column i is a string function's
// LONGTEXT(n) result (longTextDecl).
func setOpLongTextLeaf(leaves [][]string, i int) bool {
	for _, leaf := range leaves {
		if i < len(leaf) && plainLongText(leaf[i]) != leaf[i] && strings.HasPrefix(strings.ToUpper(leaf[i]), "LONGTEXT(") {
			return true
		}
	}
	return false
}
