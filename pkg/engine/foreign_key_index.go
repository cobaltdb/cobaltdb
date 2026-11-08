package engine

import (
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// indexForeignKeys gives each foreign key of table that no index or
// primary key starts with an index on its columns, as InnoDB does: named
// after the constraint, or after the first column of an unnamed key
// (prefixed with the table when the name is taken). Without it every
// parent DELETE/UPDATE read the whole child table and `WHERE parent_id =
// ?` - an ORM's most common query - scanned it; ORMs written for MySQL do
// not declare the index. It reports whether it changed the schema.
func (db *DB) indexForeignKeys(table string) (bool, error) {
	changed := false
	for _, need := range db.catalog.ForeignKeysWithoutIndex(table) {
		name, key, err := db.newIndex(table, need.Name, need.Columns)
		if err != nil { // the name is a key of the table already
			if name, key, err = db.newIndex(table, "", need.Columns); err != nil {
				return changed, err
			}
		}
		idx := &query.CreateIndexStmt{
			Index:    name,
			KeyName:  key,
			Table:    table,
			Columns:  need.Columns,
			Implicit: true,
		}
		if err := db.catalog.CreateIndex(idx); err != nil {
			return changed, fmt.Errorf("creating the index of foreign key %s: %w", need.Name, err)
		}
		changed = true
	}
	return changed, nil
}

// refuseForeignKeyIndexDrop refuses to drop an index a foreign key needs,
// as MySQL does (1553).
func (db *DB) refuseForeignKeyIndexDrop(index string) error {
	if db.catalog.IndexNeededByForeignKey(index) {
		return fmt.Errorf("cannot drop index '%s': needed in a foreign key constraint", index)
	}
	return nil
}

// createUserIndex creates an index a statement asked for. As in MySQL, an
// implicit foreign key index (created by indexForeignKeys) gives way: one
// with the same name on the table is replaced (dumps write it as their own
// CREATE INDEX after the CREATE TABLE that made it again, which failed
// with "index already exists"), and ones the new index makes unnecessary
// are dropped.
func (db *DB) createUserIndex(idx *query.CreateIndexStmt) error {
	drop, err := db.bindFunctionalKeyParts(idx) // functional_index.go
	if err != nil {
		return err
	}
	if err := db.createBoundUserIndex(idx); err != nil {
		drop()
		return err
	}
	return nil
}

func (db *DB) createBoundUserIndex(idx *query.CreateIndexStmt) error {
	if db.catalog.IsImplicitIndexOf(idx.Index, idx.Table) {
		if err := db.catalog.DropIndex(idx.Index); err != nil {
			return err
		}
		if err := db.catalog.CreateIndex(idx); err != nil {
			_, _ = db.indexForeignKeys(idx.Table) // put the key's index back
			return err
		}
	} else if err := db.catalog.CreateIndex(idx); err != nil {
		return err
	}
	return db.dropRedundantImplicitIndexes(idx.Table)
}

// dropRedundantImplicitIndexes drops table's implicit foreign key indexes
// another index now serves.
func (db *DB) dropRedundantImplicitIndexes(table string) error {
	for _, name := range db.catalog.RedundantImplicitIndexes(table) {
		if err := db.catalog.DropIndex(name); err != nil {
			return err
		}
	}
	return nil
}
