package engine

import (
	"errors"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// errWrongAutoKey is MySQL's 1075 (ER_WRONG_AUTO_KEY): InnoDB requires a
// table's one AUTO_INCREMENT column to be the first column of a key. The
// engine accepted `CREATE TABLE t (id INT AUTO_INCREMENT, v INT)` and
// `PRIMARY KEY (g, n)` with n AUTO_INCREMENT, which MySQL refuses, so a
// schema built here did not load into MySQL.
var errWrongAutoKey = errors.New("Incorrect table definition; there can be only one auto column and it must be defined as a key") //nolint:staticcheck // MySQL's message (1075)

// createTableAutoKeyError checks a CREATE TABLE's AUTO_INCREMENT column.
func createTableAutoKeyError(stmt *query.CreateTableStmt) error {
	var auto []*query.ColumnDef
	for _, col := range stmt.Columns {
		if col.AutoIncrement {
			auto = append(auto, col)
		}
	}
	if len(auto) == 0 {
		return nil
	}
	if len(auto) > 1 {
		return errWrongAutoKey
	}
	col := auto[0]
	// An AUTO_INCREMENT column is NOT NULL in MySQL, declared so or not.
	col.NotNull = true
	if col.PrimaryKey || col.Unique {
		return nil
	}
	leads := func(cols []string) bool {
		return len(cols) > 0 && strings.EqualFold(cols[0], col.Name)
	}
	if leads(stmt.PrimaryKey) {
		return nil
	}
	for _, u := range stmt.UniqueConstraints {
		if leads(u) {
			return nil
		}
	}
	for _, u := range stmt.NamedUniqueConstraints {
		if leads(u.Columns) {
			return nil
		}
	}
	for _, idx := range stmt.Indexes {
		if !idx.FullText && leads(idx.Columns) {
			return nil
		}
	}
	return errWrongAutoKey
}

// alterTableAutoKeyError checks the columns an ALTER TABLE makes
// AUTO_INCREMENT (ADD, MODIFY, CHANGE): each must lead a key the table
// has or the statement adds, and the table may have only one.
func (db *DB) alterTableAutoKeyError(actions []*query.AlterTableStmt) error {
	if len(actions) == 0 {
		return nil
	}
	var newAuto []*query.ColumnDef
	for _, a := range actions {
		switch a.Action {
		case "ADD", "MODIFY", "CHANGE":
			if a.Column.AutoIncrement {
				a.Column.NotNull = true // as in CREATE TABLE
				col := a.Column
				newAuto = append(newAuto, &col)
			}
		}
	}
	if len(newAuto) == 0 {
		return nil
	}
	if len(newAuto) > 1 {
		return errWrongAutoKey
	}
	col := newAuto[0]
	table, err := db.catalog.GetTable(actions[0].Table)
	if err != nil {
		return nil // the action reports the missing table
	}
	// Another AUTO_INCREMENT column the statement leaves in place.
	for _, c := range table.Columns {
		if !c.AutoIncrement || strings.EqualFold(c.Name, col.Name) {
			continue
		}
		replaced := false
		for _, a := range actions {
			if (a.Action == "CHANGE" || a.Action == "MODIFY" || a.Action == "DROP") &&
				(strings.EqualFold(a.OldName, c.Name) || strings.EqualFold(a.NewName, c.Name) || strings.EqualFold(a.Column.Name, c.Name)) {
				replaced = true
			}
		}
		if !replaced {
			return errWrongAutoKey
		}
	}
	if col.PrimaryKey || col.Unique {
		return nil
	}
	name := col.Name
	leads := func(cols []string) bool {
		return len(cols) > 0 && strings.EqualFold(cols[0], name)
	}
	for _, a := range actions {
		switch a.Action {
		case "ADD_PRIMARY_KEY", "ADD_INDEX", "ADD_CONSTRAINT":
			if a.Action != "ADD_CONSTRAINT" || a.ConstraintType == "UNIQUE" || a.ConstraintType == "INDEX" {
				if leads(a.ConstraintColumns) {
					return nil
				}
			}
		}
	}
	// Keys the table has, unless the statement drops them; a CHANGE keeps
	// the keys of the column it renames.
	oldName := name
	for _, a := range actions {
		if a.Action == "CHANGE" && strings.EqualFold(a.Column.Name, name) && a.OldName != "" {
			oldName = a.OldName
		}
	}
	dropsPK := false
	for _, a := range actions {
		if a.Action == "DROP_PRIMARY_KEY" {
			dropsPK = true
		}
	}
	if !dropsPK && len(table.PrimaryKey) > 0 && strings.EqualFold(table.PrimaryKey[0], oldName) {
		return nil
	}
	for _, idx := range db.catalog.GetTableIndexes(table.Name) {
		if len(idx.Columns) > 0 && strings.EqualFold(idx.Columns[0], oldName) {
			return nil
		}
	}
	return errWrongAutoKey
}
