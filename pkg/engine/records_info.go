package engine

import (
	"context"
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// recordsInfo is what MySQL's OK packet says for DDL that copies or
// indexes rows ("Records: n  Duplicates: 0  Warnings: w", Result.RecordsInfo):
// ALTER TABLE (but a lone RENAME TO), CREATE/DROP INDEX and CREATE TABLE
// ... SELECT. An ALTER TABLE MySQL runs by copying the table reports the
// rows copied, also as affected rows; others report none.
type recordsInfo struct {
	table  string // the table an ALTER copies, by its final name
	copies bool
	ctas   bool
}

// recordsInfoFor decides stmt's info before it runs (an ALTER's copy
// decision reads the table as it was); nil for other statements.
func (db *DB) recordsInfoFor(stmt query.Statement) *recordsInfo {
	switch s := stmt.(type) {
	case *query.AlterTableStmt:
		actions := append([]*query.AlterTableStmt{s}, s.More...)
		table, renameOnly, keysOnly := s.Table, true, true
		for _, a := range actions {
			if a.Action == "RENAME_TABLE" {
				table = a.NewName
			} else {
				renameOnly = false
			}
			keysOnly = keysOnly && a.KeysToggle
		}
		if renameOnly || keysOnly {
			return nil // DISABLE/ENABLE KEYS alone: a plain OK, as in MySQL
		}
		return &recordsInfo{table: table, copies: db.alterCopies(s.Table, actions)}
	case *query.CreateIndexStmt, *query.DropIndexStmt:
		return &recordsInfo{}
	case *query.CreateTableStmt:
		if s.AsSelect != nil {
			if s.IfNotExists {
				if _, err := db.catalog.GetTable(s.Table); err == nil {
					return nil // skipped with note 1050: a plain OK
				}
			}
			return &recordsInfo{ctas: true}
		}
	}
	return nil
}

// finish sets result's info once the statement succeeded.
func (ri *recordsInfo) finish(ctx context.Context, db *DB, stmt query.Statement, result *Result) {
	switch {
	case ri.ctas:
		result.records = result.RowsAffected
	case ri.copies:
		n, err := db.countTableRows(ctx, ri.table)
		if err != nil {
			return
		}
		result.RowsAffected, result.records = n, n
	}
	result.duplicates, result.hasInfo = 0, true
	if a, ok := stmt.(*query.AlterTableStmt); ok {
		db.noteIgnoredReorder(a)
	}
}

// noteIgnoredReorder is MySQL's warning for ALTER TABLE ... ORDER BY of a
// table whose rows InnoDB keeps in key order (a primary key, or a UNIQUE
// key over NOT NULL columns, which it clusters by).
func (db *DB) noteIgnoredReorder(stmt *query.AlterTableStmt) {
	reorder := false
	for _, a := range append([]*query.AlterTableStmt{stmt}, stmt.More...) {
		reorder = reorder || a.Reorder
	}
	if !reorder {
		return
	}
	t, err := db.catalog.GetTable(stmt.Table)
	if err != nil {
		return
	}
	clustered := len(t.PrimaryKey) > 0
	if !clustered {
		for _, idx := range db.catalog.GetTableIndexes(stmt.Table) {
			if !idx.Unique {
				continue
			}
			notNull := len(idx.Columns) > 0
			for _, c := range idx.Columns {
				col := t.GetColumnIndex(c)
				notNull = notNull && col >= 0 && t.Columns[col].NotNull
			}
			clustered = clustered || notNull
		}
	}
	if clustered {
		catalog.NoteWarning(&CodedError{Code: 1105, Msg: fmt.Sprintf("ORDER BY ignored as there is a user-defined clustered index in the table '%s'", stmt.Table)})
	}
}

// countTableRows counts table's rows as the running statement sees them.
func (db *DB) countTableRows(ctx context.Context, table string) (int64, error) {
	st, err := query.Parse("SELECT COUNT(*) FROM " + query.QuoteIdentifier(table))
	if err != nil {
		return 0, err
	}
	rows, err := db.query(ctx, "", st, nil)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int64
	if rows.Next() {
		if err := rows.Scan(&n); err != nil {
			return 0, err
		}
	}
	return n, nil
}
