package catalog

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// errIncorrectPrefixKey is MySQL's 1089 for a key prefix length on a
// column that takes none or longer than the column.
var errIncorrectPrefixKey = errors.New("Incorrect prefix key; the used key part isn't a string, the used length is longer than the key part, or the storage engine doesn't support unique prefix keys") //nolint:staticcheck // MySQL's message (1089)

var (
	sizedStringType = regexp.MustCompile(`^(?:NATIONAL\s+)?(VARCHAR|CHAR|NCHAR|NVARCHAR|CHARACTER VARYING|CHARACTER|VARBINARY|BINARY)\s*(?:\((\d+)\))?`)
	lobStringType   = regexp.MustCompile(`^(TINY|MEDIUM|LONG)?(TEXT|BLOB)\b`)
)

// keyPartOptions checks the prefix lengths of a key's parts (`c(10)`,
// kept in options as "(10)" or "(10) DESC") against the columns' declared
// types, as MySQL does: a prefix needs a string or binary column and may
// not exceed a CHAR/VARCHAR/BINARY/VARBINARY column's length (1089); one
// equal to it is the whole column, which MySQL shows without a prefix.
// Columns without a recorded declared type are left as written.
func keyPartOptions(table *TableDef, cols, options []string) ([]string, error) {
	if len(options) != len(cols) {
		return options, nil
	}
	out := options
	for i, opt := range options {
		if !strings.HasPrefix(opt, "(") {
			continue
		}
		end := strings.IndexByte(opt, ')')
		n, err := strconv.Atoi(opt[1:max(end, 1)])
		if end < 0 || err != nil {
			continue
		}
		ci := table.GetColumnIndex(cols[i])
		if ci < 0 {
			continue
		}
		declared := strings.ToUpper(strings.TrimSpace(table.Columns[ci].SQLType))
		if declared == "" {
			continue
		}
		if lobStringType.MatchString(declared) {
			continue
		}
		m := sizedStringType.FindStringSubmatch(declared)
		if m == nil {
			return nil, errIncorrectPrefixKey
		}
		length := 1
		if m[2] != "" {
			length, _ = strconv.Atoi(m[2])
		}
		if n > length {
			return nil, errIncorrectPrefixKey
		}
		if n == length {
			if &out[0] == &options[0] {
				out = append([]string(nil), options...)
			}
			out[i] = opt[end+1:]
		}
	}
	return out, nil
}

// lobKeyPartError is MySQL's error for a key part that indexes a whole
// TEXT or BLOB column (1170: it needs a prefix length, `t(100)`) or a JSON
// column (3152: index a generated column over a JSON path instead), for
// keys a statement declares (FULLTEXT and SPATIAL keys take whole columns).
// Columns without a recorded declared type pass. Only MySQL protocol
// sessions are checked (updateSetSequential marks their statements): the
// embedded API keeps SQLite's habit of indexing TEXT columns.
func lobKeyPartError(table *TableDef, cols, options []string) error {
	if !updateSetSequential() {
		return nil
	}
	for i, name := range cols {
		ci := table.GetColumnIndex(name)
		if ci < 0 || table.Columns[ci].Hidden {
			continue
		}
		col := &table.Columns[ci]
		declared := strings.ToUpper(strings.TrimSpace(col.SQLType))
		if i < len(options) && strings.HasPrefix(options[i], "(") {
			continue // a prefix length
		}
		switch {
		case lobStringType.MatchString(declared):
			return &KeyDefinitionError{fmt.Sprintf("BLOB/TEXT column '%s' used in key specification without a key length", col.Name)} // MySQL's 1170
		case declared == "JSON":
			return &KeyDefinitionError{fmt.Sprintf("JSON column '%s' supports indexing only via generated columns on a specified JSON path.", col.Name)} // MySQL's 3152
		}
	}
	return nil
}

// LOBKeyPartError is lobKeyPartError for a key a statement adds to
// table: nil for an unknown table.
func (c *Catalog) LOBKeyPartError(table string, cols, options []string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return nil
	}
	return lobKeyPartError(t, cols, options)
}

// KeyDefinitionError is a key MySQL refuses for its columns' types (1170,
// 3152); callers that add context to index errors return it as is, so the
// MySQL protocol sends MySQL's text.
type KeyDefinitionError struct{ msg string }

func (e *KeyDefinitionError) Error() string { return e.msg }

// keysAfterChangeLocked checks the keys a changed column of table takes
// part in against its new type (MODIFY/CHANGE to TEXT, BLOB or JSON of a
// column a key indexes whole: 1170, 3152), as MySQL does.
func (c *Catalog) keysAfterChangeLocked(table *TableDef, column string) error {
	if containsFold(table.PrimaryKey, column) {
		if err := lobKeyPartError(table, table.PrimaryKey, table.PrimaryKeyOptions); err != nil {
			return err
		}
	}
	for _, idx := range c.indexes {
		if idx == nil || idx.Hidden || idx.Implicit || idx.Spatial || !strings.EqualFold(idx.TableName, table.Name) || !containsFold(idx.Columns, column) {
			continue
		}
		if err := lobKeyPartError(table, idx.Columns, idx.ColumnOptions); err != nil {
			return err
		}
	}
	return nil
}

// CreateTableKeyPrefixError is the 1089 a CREATE TABLE's keys give for a
// prefix length their column's type does not take, with the position in
// stmt.Indexes of the first key giving it (-1 without one).
func CreateTableKeyPrefixError(stmt *query.CreateTableStmt) (int, error) {
	table := &TableDef{Columns: make([]ColumnDef, len(stmt.Columns))}
	for i, col := range stmt.Columns {
		table.Columns[i] = ColumnDef{Name: col.Name, SQLType: col.SQLType}
	}
	for i, idx := range stmt.Indexes {
		if _, err := keyPartOptions(table, idx.Columns, idx.ColumnOptions); err != nil {
			return i, err
		}
	}
	return -1, nil
}

// PrimaryKeyTypeError is the error MySQL gives first when a MODIFY or
// CHANGE of the primary key column old of table gives it a type no key
// part takes whole (1170, 3152), before its NULL is refused (1171); nil
// otherwise.
func (c *Catalog) PrimaryKeyTypeError(table, old, sqlType string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, err := c.getTableLocked(table)
	if err != nil || sqlType == "" {
		return nil
	}
	ci := t.GetColumnIndex(old)
	if ci < 0 {
		return nil
	}
	copied := *t
	copied.Columns = append([]ColumnDef(nil), t.Columns...)
	copied.Columns[ci].SQLType = sqlType
	return lobKeyPartError(&copied, copied.PrimaryKey, copied.PrimaryKeyOptions)
}
