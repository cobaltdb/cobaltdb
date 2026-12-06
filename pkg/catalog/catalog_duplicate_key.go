package catalog

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// DuplicateKeyError is a UNIQUE or PRIMARY KEY violation. Error() keeps the
// engine's wording; MySQLMessage gives MySQL 8's "Duplicate entry 'v' for
// key 'table.key'", which clients parse for the key name (Prisma's P2002
// target, Rails/Laravel unique-violation handlers).
type DuplicateKeyError struct {
	Table string // logical table name ("" when not known)
	Key   string // "PRIMARY", the UNIQUE column, or the unique index name
	Value string // the duplicate value, composite parts joined with '-'
	msg   string
}

func (e *DuplicateKeyError) Error() string { return e.msg }

// MySQLMessage words the error as MySQL 8 does.
func (e *DuplicateKeyError) MySQLMessage() string {
	key := e.Key
	if e.Table != "" {
		key = e.Table + "." + key
	}
	return "Duplicate entry '" + e.Value + "' for key '" + key + "'"
}

// duplicatePrimaryKeyError reports a duplicate primary key with its value.
func duplicatePrimaryKeyError[K ~string | ~[]byte](table string, key K) error {
	v := displayRowKey(string(key))
	return &DuplicateKeyError{
		Table: table, Key: "PRIMARY", Value: v,
		msg: fmt.Sprintf("UNIQUE constraint failed: duplicate primary key value '%s'", v),
	}
}

// duplicateColumnError reports a duplicate value of a UNIQUE column.
func duplicateColumnError(table, column string, value interface{}) error {
	v := ValueToStringKey(value)
	return &DuplicateKeyError{
		Table: table, Key: column, Value: v,
		msg: fmt.Sprintf("UNIQUE constraint failed: %s (duplicate value '%s')", column, v),
	}
}

// duplicateIndexError reports a duplicate key of a unique index. indexKey is
// the index tree key (type-tagged parts separated by NUL). The hidden index
// enforcing a case-insensitive primary key is reported as PRIMARY.
func duplicateIndexError(table string, index *IndexDef, indexName, indexKey string) error {
	key := indexName
	if index != nil && index.Hidden && strings.HasSuffix(indexName, "__pk_ci") {
		key = "PRIMARY"
	} else if index != nil && index.KeyName != "" {
		key = index.KeyName
	}
	return &DuplicateKeyError{
		Table: table, Key: key, Value: mysqlIndexKeyValue(indexKey),
		msg: fmt.Sprintf("UNIQUE constraint failed: duplicate value '%s' in index %s", displayIndexKey(indexKey), indexName),
	}
}

// duplicateIndexRowError is duplicateIndexError for a row being written:
// a case-insensitive (folded) index keeps lower-cased values, so the value
// MySQL reports - the one written, 'A', not the key 'a' - is taken from
// the row, as is a DECIMAL value, which MySQL writes at its column's scale
// ('0.0' for DECIMAL(4,1), not the key's '0'), and the prefix of the value
// written for a prefix-keyed index ('ABC' for 'ABC2', not the key 'abc').
func duplicateIndexRowError(table *TableDef, index *IndexDef, indexName, indexKey string, row []interface{}) error {
	err := duplicateIndexError(table.Name, index, indexName, indexKey)
	if index == nil || row == nil {
		return err
	}
	rewrite := index.Folded || index.prefixKeyed()
	parts := make([]string, 0, len(index.Columns))
	for _, col := range index.Columns {
		i := table.GetColumnIndex(col)
		if i < 0 || i >= len(row) || i >= len(table.Columns) {
			return err
		}
		v := row[i]
		if index.prefixKeyed() {
			v = prefixKeyText(index, &table.Columns[i], v) // MySQL names the prefix
		}
		switch text, scaled := decimalKeyText(&table.Columns[i], v); {
		case row[i] == nil:
			parts = append(parts, "NULL")
		case scaled:
			parts = append(parts, text)
			rewrite = true
		default:
			parts = append(parts, ValueToStringKey(v))
		}
	}
	if rewrite {
		err.(*DuplicateKeyError).Value = strings.Join(parts, "-")
	}
	return err
}

// decimalKeyText is v written at its DECIMAL(p,s) column's scale s > 0.
func decimalKeyText(col *ColumnDef, v interface{}) (string, bool) {
	l := declaredLimitsFor(col.SQLType)
	if !l.isDecimal || l.scale <= 0 {
		return "", false
	}
	switch x := v.(type) {
	case float64:
		return query.FloatAtScale(x, l.scale), true
	case int64:
		return strconv.FormatInt(x, 10) + "." + strings.Repeat("0", l.scale), true
	case query.Decimal:
		return x.Rat().FloatString(l.scale), true
	}
	return "", false
}

// mysqlIndexKeyValue shows an index key as MySQL does: the values without
// their type tags, composite parts joined with '-'.
func mysqlIndexKeyValue(key string) string {
	parts := strings.Split(key, "\x00")
	for i, p := range parts {
		if len(p) >= 2 && p[1] == ':' {
			parts[i] = p[2:]
		}
	}
	return strings.Join(parts, "-")
}
