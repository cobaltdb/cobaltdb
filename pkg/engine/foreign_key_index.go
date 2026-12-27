package engine

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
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
		if _, err := db.createImplicitIndex(table, need); err != nil {
			return changed, err
		}
		changed = true
	}
	return changed, nil
}

// createImplicitIndex creates the index InnoDB generates for a foreign
// key and returns its name.
func (db *DB) createImplicitIndex(table string, need catalog.ForeignKeyIndexNeed) (string, error) {
	name, key, err := db.newIndex(table, need.Name, need.Columns)
	if err != nil { // the name is a key of the table already
		if name, key, err = db.newIndex(table, "", need.Columns); err != nil {
			return "", err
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
		return "", fmt.Errorf("creating the index of foreign key %s: %w", need.Name, err)
	}
	return name, nil
}

// indexAddedForeignKey indexes the foreign key ALTER TABLE ... ADD FOREIGN
// KEY just added to table. As in InnoDB, a key that only implicit indexes
// serve gets a generated index of its own (named after it), and the
// generated indexes it covers are dropped: dropping a constraint and
// adding it back under another name showed the old index name in SHOW
// CREATE TABLE.
func (db *DB) indexAddedForeignKey(table string) error {
	db.catalog.MoveServingImplicitIndexLast(table)
	if need, ok := db.catalog.NewForeignKeyIndexNeed(table); ok {
		// A name taken by another key keeps the existing index.
		if name, err := db.createImplicitIndex(table, need); err == nil {
			if err := db.dropRedundantImplicitIndexes(table, name); err != nil {
				return err
			}
		}
	}
	_, err := db.indexForeignKeys(table)
	return err
}

// refuseForeignKeyIndexDrop refuses to drop an index a foreign key needs,
// as MySQL does (1553).
// shown is the name the statement used (the in-table name).
func (db *DB) refuseForeignKeyIndexDrop(index, shown string) error {
	if db.catalog.IndexNeededByForeignKey(index) {
		return foreignKeyIndexDropError(shown)
	}
	return nil
}

// foreignKeyIndexDropError is MySQL's 1553 for a DROP INDEX of index.
func foreignKeyIndexDropError(index string) error {
	return fmt.Errorf("Cannot drop index '%s': needed in a foreign key constraint", index) //nolint:staticcheck // MySQL's message (1553)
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
	db.catalog.NoteDuplicateIndex(idx.Table, idx.Index) // MySQL's 1831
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
	return db.dropRedundantImplicitIndexes(idx.Table, idx.Index)
}

// dropRedundantImplicitIndexes drops table's implicit foreign key indexes
// another key now covers (never keep), one at a time: of two implicit
// indexes on the same columns one stays.
func (db *DB) dropRedundantImplicitIndexes(table, keep string) error {
	for i := 0; i < 64; i++ {
		names := db.catalog.RedundantImplicitIndexes(table, keep)
		if len(names) == 0 {
			return nil
		}
		if err := db.catalog.DropIndex(names[0]); err != nil {
			return err
		}
	}
	return nil
}

// orderCreateTableKeys puts the generated index of each foreign key of a
// CREATE TABLE where the key is defined among the table's keys, as MySQL
// lists them: (KEY idx_s (s), CONSTRAINT fk_c FOREIGN KEY (c) ..., KEY
// idx_e (e)) shows idx_s, fk_c, idx_e. The generated indexes are created
// after the table's own keys (which may serve the foreign keys), so they
// came last.
func (db *DB) orderCreateTableKeys(stmt *query.CreateTableStmt, keyNames map[string]string) {
	hasFK := false
	for _, ref := range stmt.KeyOrder {
		if strings.HasPrefix(ref, "f:") {
			hasFK = true
			break
		}
	}
	if !hasFK {
		return
	}
	var order []string
	for _, ref := range stmt.KeyOrder {
		kind, arg, _ := strings.Cut(ref, ":")
		switch kind {
		case "f":
			i, err := strconv.Atoi(arg)
			if err != nil || i < 0 || i >= len(stmt.ForeignKeys) || stmt.ForeignKeys[i] == nil {
				continue
			}
			if name := db.catalog.ImplicitIndexFor(stmt.Table, stmt.ForeignKeys[i].Columns); name != "" {
				// At the last foreign key over the columns, which MySQL
				// generated it for.
				for k, n := range order {
					if n == name {
						order = append(order[:k], order[k+1:]...)
						break
					}
				}
				order = append(order, name)
			}
		case "c":
			if name := keyNames["c:"+strings.ToLower(arg)]; name != "" {
				order = append(order, name)
			}
		default:
			if name := keyNames[ref]; name != "" {
				order = append(order, name)
			}
		}
	}
	db.catalog.OrderTableIndexes(stmt.Table, order)
}
