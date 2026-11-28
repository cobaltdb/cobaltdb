package engine

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Functional indexes (MySQL 8.0.13): a key part written (expr) is stored,
// as MySQL does, in a hidden generated column (functionalColumnName) that
// the index covers. Hidden columns are
// computed on every write like other generated columns, left out of
// SELECT * and of positional INSERT, and absent from metadata; SHOW CREATE
// TABLE and SHOW INDEX print the expression. The catalog uses the index
// for a WHERE that repeats the expression (catalog_invisible.go:
// functionalIndexWhere). DROP INDEX drops the hidden columns.

// functionalColumnName names part k of index's hidden column: a valid
// column name (letters, digits, underscores, at most 64 characters).
func functionalColumnName(index string, part int) string {
	return functionalColumnPrefix(index) + strconv.Itoa(part)
}

func functionalColumnPrefix(index string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(index) {
		if r == '_' || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	name := b.String()
	if len(name) > 48 {
		name = name[:48]
	}
	return "__fidx_" + name + "_"
}

// bindFunctionalKeyParts replaces idx's functional key parts by hidden
// generated columns added to the table; drop undoes them when the index
// is not created.
func (db *DB) bindFunctionalKeyParts(idx *query.CreateIndexStmt) (drop func(), err error) {
	var added []string
	drop = func() {
		for _, name := range added {
			_ = db.catalog.AlterTableDropColumn(&query.AlterTableStmt{Table: idx.Table, Action: "DROP", NewName: name})
		}
	}
	cols := append([]string(nil), idx.Columns...)
	for k, col := range cols {
		if !query.IsFunctionalKeyPart(col) {
			continue
		}
		parsed, err := query.Parse("SELECT " + col[1:len(col)-1])
		sel, ok := parsed.(*query.SelectStmt)
		if err != nil || !ok || len(sel.Columns) != 1 {
			drop()
			return func() {}, fmt.Errorf("invalid functional key part %s", col)
		}
		if _, plain := sel.Columns[0].(*query.Identifier); plain {
			drop()
			return func() {}, fmt.Errorf("Functional index on a column is not supported. Consider using a regular index instead.") //nolint:staticcheck // MySQL's message (3756)
		}
		if err := db.catalog.FunctionalKeyPartAllowed(idx.Index, sel.Columns[0]); err != nil {
			drop()
			return func() {}, err
		}
		name := functionalColumnName(idx.Index, k)
		add := &query.AlterTableStmt{Table: idx.Table, Action: "ADD",
			Column: query.ColumnDef{Name: name, Generated: sel.Columns[0], Hidden: true, Invisible: true}}
		if err := db.catalog.AlterTableAddColumn(add); err != nil {
			drop()
			return func() {}, err
		}
		added = append(added, name)
		cols[k] = name
	}
	idx.Columns = cols
	return drop, nil
}

// dropFunctionalColumns drops the hidden columns of a dropped index.
func (db *DB) dropFunctionalColumns(table, index string) {
	t, err := db.catalog.GetTable(table)
	if err != nil {
		return
	}
	prefix := functionalColumnPrefix(index)
	var names []string
	for _, col := range t.Columns {
		if col.Hidden && strings.HasPrefix(col.Name, prefix) {
			names = append(names, col.Name)
		}
	}
	for _, name := range names {
		_ = db.catalog.AlterTableDropColumn(&query.AlterTableStmt{Table: table, Action: "DROP", NewName: name})
	}
}

// createIndexWithFunctionalParts runs create for idx after binding its
// functional key parts, dropping their columns again when it fails.
func (db *DB) createIndexWithFunctionalParts(idx *query.CreateIndexStmt, create func(*query.CreateIndexStmt) error) error {
	drop, err := db.bindFunctionalKeyParts(idx)
	if err != nil {
		return err
	}
	if err := create(idx); err != nil {
		drop()
		return err
	}
	return nil
}

// functionalKeyParts writes an index's hidden columns back as their key
// parts, "(expr)", so the index can be created again elsewhere (CREATE
// TABLE LIKE).
func (db *DB) functionalKeyParts(table string, cols []string) []string {
	t, err := db.catalog.GetTable(table)
	if err != nil {
		return cols
	}
	out := append([]string(nil), cols...)
	for i, name := range out {
		for _, col := range t.Columns {
			if col.Hidden && strings.EqualFold(col.Name, name) {
				out[i] = "(" + col.Generated + ")"
			}
		}
	}
	return out
}

// upsertFunctionalKeyValue is, for ON DUPLICATE KEY UPDATE, the value a
// generated column (a hidden functional key part, or a declared generated
// column with a UNIQUE key) takes for an inserted row: its expression
// with the row's value expressions for the columns it reads; ok false
// when it reads a column the INSERT does not give.
func upsertFunctionalKeyValue(table *catalog.TableDef, column string, colPos map[string]int, row []query.Expression) (query.Expression, bool) {
	if table == nil {
		return nil, false
	}
	for _, col := range table.Columns {
		if col.Generated == "" || !strings.EqualFold(col.Name, column) {
			continue
		}
		parsed, err := query.Parse("SELECT " + col.Generated)
		sel, ok := parsed.(*query.SelectStmt)
		if err != nil || !ok || len(sel.Columns) != 1 {
			return nil, false
		}
		values := make(map[string]query.Expression, len(colPos))
		for name, pos := range colPos {
			if pos < len(row) {
				values[name] = row[pos]
			}
		}
		return catalog.SubstituteIdentifiers(sel.Columns[0], values)
	}
	return nil, false
}
