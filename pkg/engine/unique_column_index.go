package engine

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// indexUniqueColumns gives every column of table declared UNIQUE at column
// level without a unique index of its own (`email VARCHAR(255) UNIQUE`,
// the shape every ORM emits) a unique index named after the column, as
// MySQL does, and drops the column flag so the index is the constraint.
// Such a column was checked by reading and decoding the whole table on
// every INSERT, UPDATE and COMMIT, and `WHERE email = ?` scanned it:
// loading 40,000 rows took 7 minutes, and each INSERT took 46 ms. `ALTER
// TABLE ... DROP INDEX email`, which ORMs emit to drop such a constraint,
// failed with "index not found". It reports whether it changed the schema.
func (db *DB) indexUniqueColumns(table string) (bool, error) {
	changed := false
	for _, col := range db.catalog.UniqueColumnsWithoutIndex(table) {
		if _, err := db.indexUniqueColumnNamed(table, col, ""); err != nil {
			return changed, err
		}
		changed = true
	}
	return changed, nil
}

// indexUniqueColumnNamed gives column col of table its unique index,
// named keyName in the table ("" names it after the column, as MySQL
// does), and drops the column flag.
func (db *DB) indexUniqueColumnNamed(table, col, keyName string) (bool, error) {
	name, key, err := db.newIndex(table, keyName, []string{col})
	if err != nil {
		return false, err
	}
	idx := &query.CreateIndexStmt{
		Index:   name,
		KeyName: key,
		Table:   table,
		Columns: []string{col},
		Unique:  true,
	}
	if err := db.createUserIndex(idx); err != nil {
		if kd := (*catalog.KeyDefinitionError)(nil); errors.As(err, &kd) {
			return false, kd // TEXT col UNIQUE (1170)
		}
		return false, fmt.Errorf("creating the unique index of column %s: %w", col, err)
	}
	if err := db.catalog.ClearColumnUnique(table, col); err != nil {
		return true, err
	}
	return true, nil
}

// indexAllUniqueColumns runs indexUniqueColumns and indexForeignKeys over
// every table of a database opened from disk, so databases created before
// column UNIQUE and foreign keys got indexes get theirs, and persists the
// schema if it changed. A table whose unique index cannot be built (its
// rows already hold a duplicate) keeps the column check and is reported in
// the log.
func (db *DB) indexAllUniqueColumns() error {
	changed := false
	for _, table := range db.catalog.ListTables() {
		c, err := db.indexUniqueColumns(table)
		changed = changed || c
		if err != nil {
			if l := db.options.CoreStorage.Logger; l != nil {
				l.Warnf("table %s: %v; its UNIQUE column is checked without an index", table, err)
			}
		}
		// Foreign keys created before they got an index, as in InnoDB.
		c, err = db.indexForeignKeys(table)
		changed = changed || c
		if err != nil {
			if l := db.options.CoreStorage.Logger; l != nil {
				l.Warnf("table %s: %v; the foreign key is checked without an index", table, err)
			}
		}
	}
	// Composite indexes built before they held rows with NULL values are
	// rebuilt once, so prefix lookups use them (a Laravel morph key with
	// deleted_at was never used and every lookup read the whole table);
	// so are folded indexes built with older folding rules, whose keys
	// lookups would no longer find.
	for _, table := range db.catalog.IndexesWithoutNullEntries() {
		if err := db.catalog.Reindex(table); err != nil {
			if l := db.options.CoreStorage.Logger; l != nil {
				l.Warnf("table %s: rebuilding indexes: %v", table, err)
			}
			continue
		}
		changed = true
	}
	// Unique indexes declared with column prefixes but built before
	// prefixes were enforced keep enforcing whole values: they are left as
	// they are (rows sharing a prefix may exist) and named, with the
	// statement that moves them to prefix keys.
	if legacy := db.catalog.LegacyUniquePrefixIndexes(); len(legacy) > 0 {
		if l := db.options.CoreStorage.Logger; l != nil {
			l.Warnf("unique indexes %s were built before key prefixes were enforced and still compare whole values; REINDEX their tables to enforce the prefixes", strings.Join(legacy, ", "))
		}
	}
	if !changed {
		return nil
	}
	return db.persistSchema()
}
