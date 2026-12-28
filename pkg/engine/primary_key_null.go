package engine

import (
	"errors"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// errNullPrimaryKeyPart is MySQL's 1171 (ER_PRIMARY_CANT_HAVE_NULL): a
// column declared NULL cannot be part of the primary key. The engine
// accepted `id INT NULL PRIMARY KEY` and `MODIFY c INT NULL` of a key
// column and silently kept the column NOT NULL, so a schema built here
// did not load into MySQL and the ALTER did not do what it said.
var errNullPrimaryKeyPart = errors.New("All parts of a PRIMARY KEY must be NOT NULL; if you need NULL in a key, use UNIQUE instead") //nolint:staticcheck // MySQL's message (1171)

// createTableNullKeyError refuses a CREATE TABLE whose primary key has a
// column declared NULL.
func createTableNullKeyError(stmt *query.CreateTableStmt) error {
	for _, col := range stmt.Columns {
		if col.ExplicitNull && (col.PrimaryKey || containsFold(stmt.PrimaryKey, col.Name)) {
			return errNullPrimaryKeyPart
		}
	}
	return nil
}

// alterTableNullKeyError refuses an ALTER TABLE that declares a column
// NULL (ADD, MODIFY, CHANGE) while the column is in the primary key the
// table keeps or the statement adds.
func (db *DB) alterTableNullKeyError(actions []*query.AlterTableStmt) error {
	var keep []string
	dropsPK := false
	for _, a := range actions {
		switch a.Action {
		case "DROP_PRIMARY_KEY":
			dropsPK = true
		case "ADD_PRIMARY_KEY":
			keep = append(keep, a.ConstraintColumns...)
		case "ADD":
			if a.Column.PrimaryKey {
				keep = append(keep, a.Column.Name)
			}
		}
	}
	var table []string
	if !dropsPK && len(actions) > 0 {
		if t, err := db.catalog.GetTable(actions[0].Table); err == nil {
			table = t.PrimaryKey
		}
	}
	if len(keep) > 0 && len(table) > 0 {
		return nil // a second primary key: 1068 comes first
	}
	for _, a := range actions {
		switch a.Action {
		case "ADD", "MODIFY", "CHANGE":
		default:
			continue
		}
		if !a.Column.ExplicitNull {
			continue
		}
		old := a.Column.Name
		if a.Action == "CHANGE" && a.OldName != "" {
			old = a.OldName
		}
		if a.Action != "ADD" && containsFold(table, old) {
			// MODIFY c0 TEXT NULL of a key column: the key's 1170 first.
			if err := db.catalog.PrimaryKeyTypeError(a.Table, old, a.Column.SQLType); err != nil {
				return err
			}
		}
		if a.Column.PrimaryKey || containsFold(keep, a.Column.Name) || (a.Action != "ADD" && containsFold(table, old)) {
			return errNullPrimaryKeyPart
		}
	}
	return nil
}
