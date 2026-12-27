package engine

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Index names. MySQL names indexes per table: two tables may both have a
// KEY `user_id`, and an unnamed key is named after its first column (then
// col_2, col_3, ... within the table). The catalog keys indexes by a
// catalog-wide name, so an index whose name another table already uses is
// stored as `<table>_<name>` and remembers its in-table name
// (catalog.IndexDef.KeyName), which SHOW CREATE TABLE, SHOW INDEX,
// information_schema, duplicate key errors and DROP/RENAME INDEX ... ON
// table use. Unnamed keys were named `<table>_<cols>_idx` or
// `<table>_uniq_<n>`, which MySQL refused when loading a dump (names over
// 64 characters) and applications could not drop by MySQL's name.

// tableKeyNames maps the lower-cased in-table names of table's keys
// (indexes and full-text indexes, and PRIMARY) to their catalog names
// ("" for PRIMARY) and reports which are implicit foreign key indexes.
func (db *DB) tableKeyNames(table string) (names map[string]string, implicit map[string]bool) {
	names = map[string]string{"primary": ""}
	implicit = map[string]bool{}
	for _, idx := range db.catalog.GetTableIndexes(table) {
		key := strings.ToLower(idx.DisplayName())
		names[key] = idx.Name
		if idx.Implicit {
			implicit[key] = true
		}
	}
	for _, idx := range db.catalog.ListFTSIndexDefs() {
		if strings.EqualFold(idx.TableName, table) {
			names[strings.ToLower(idx.DisplayName())] = idx.Name
		}
	}
	return names, implicit
}

// catalogIndexNameTaken reports whether an index or full-text index uses
// name catalog-wide.
func (db *DB) catalogIndexNameTaken(name string) bool {
	if _, err := db.catalog.GetIndex(name); err == nil {
		return true
	}
	_, err := db.catalog.GetFTSIndex(name)
	return err == nil
}

// newIndex picks the catalog name and the in-table name of a new index of
// table. An unnamed index (name "") is named after its first column as
// MySQL does, made unique among the table's keys. A name
// the table already uses is MySQL's 1061, unless it is an implicit foreign
// key index, which the new index replaces (its catalog name is returned).
func (db *DB) newIndex(table, name string, cols []string) (catalogName, keyName string, err error) {
	names, implicit := db.tableKeyNames(table)
	if name == "" {
		base := db.unnamedKeyBase(table, cols)
		keyName = base
		for n := 2; ; n++ {
			lower := strings.ToLower(keyName)
			existing, used := names[lower]
			if !used {
				break
			}
			if implicit[lower] && db.implicitIndexCoveredBy(existing, cols) {
				// MySQL drops a generated foreign key index the new key
				// serves before naming it: ADD KEY (b, c) over a
				// generated b is b, which it replaces.
				return existing, keyName, nil
			}
			keyName = base + "_" + strconv.Itoa(n)
		}
	} else {
		keyName = name
		if existing, used := names[strings.ToLower(name)]; used {
			if !implicit[strings.ToLower(name)] {
				return "", "", fmt.Errorf("Duplicate key name '%s'", name) //nolint:staticcheck // MySQL's message (1061)
			}
			return existing, keyName, nil
		}
	}
	catalogName = keyName
	for n := 1; db.catalogIndexNameTaken(catalogName); n++ {
		catalogName = table + "_" + keyName
		if n > 1 {
			catalogName += "_" + strconv.Itoa(n)
		}
	}
	return catalogName, keyName, nil
}

// indexNameOnTable resolves MySQL's DROP INDEX name ON table (and RENAME
// INDEX, ALTER INDEX) to the catalog name: the index of table with that
// in-table name, else name itself or the table-prefixed name older
// versions stored without an in-table name.
func (db *DB) indexNameOnTable(table, name string) string {
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if strings.EqualFold(idx.DisplayName(), name) {
			return idx.Name
		}
	}
	if idx, err := db.catalog.GetIndex(table + "_" + name); err == nil && strings.EqualFold(idx.TableName, table) && idx.KeyName == "" {
		return table + "_" + name
	}
	return name
}

// indexToDrop is indexNameOnTable for DROP INDEX: ok is false when the
// name resolves to no index of table. Index names are catalog-wide, so
// ALTER TABLE t2 DROP INDEX k1 found and dropped t1's k1 when t2 had none.
func (db *DB) indexToDrop(table, name string) (string, bool) {
	resolved := db.indexNameOnTable(table, name)
	if idx, err := db.catalog.GetIndex(resolved); err == nil && !strings.EqualFold(idx.TableName, table) {
		return resolved, false
	}
	if idx, err := db.catalog.GetVectorIndex(resolved); err == nil && !strings.EqualFold(idx.TableName, table) {
		return resolved, false
	}
	if idx, err := db.catalog.GetFTSIndex(resolved); err == nil && !strings.EqualFold(idx.TableName, table) {
		return resolved, false
	}
	return resolved, true
}

// fullTextIndexOnTable returns the catalog name of table's full-text index
// whose in-table name is name, or "".
func (db *DB) fullTextIndexOnTable(table, name string) string {
	for _, idx := range db.catalog.ListFTSIndexDefs() {
		if strings.EqualFold(idx.TableName, table) && (strings.EqualFold(idx.DisplayName(), name) ||
			(idx.KeyName == "" && strings.EqualFold(idx.Name, table+"_"+name))) {
			return idx.Name
		}
	}
	return ""
}

// createKeyedFullTextIndex creates a FULLTEXT key of table named like
// newIndex names indexes.
func (db *DB) createKeyedFullTextIndex(table, name string, cols []string, parser, comment string) error {
	_, err := db.createNamedFullTextIndex(table, name, cols, parser, comment)
	return err
}

// createNamedFullTextIndex is createKeyedFullTextIndex returning the key's
// name within its table.
func (db *DB) createNamedFullTextIndex(table, name string, cols []string, parser, comment string) (string, error) {
	catalogName, keyName, err := db.newIndex(table, name, cols)
	if err != nil {
		return "", err
	}
	display := keyName
	if display == "" {
		display = catalogName
	}
	if err := db.catalog.CreateFTSIndexAs(catalogName, keyName, table, cols); err != nil {
		return "", err
	}
	if parser == "" && comment == "" {
		return display, nil
	}
	return display, db.catalog.SetFullTextOptions(catalogName, parser, comment)
}

// createTableKeyNames names the keys of a CREATE TABLE in definition order
// (stmt.KeyOrder), as MySQL does: an explicit name is kept, an unnamed key
// is named after its first column, made unique among the keys before it.
// An explicit name a key before it has is MySQL's 1061 (dup), also when
// that key was unnamed (`a INT UNIQUE, KEY a (b)`). The result is keyed like
// KeyOrder ("c:" entries by lower-cased column), with the order itself.
func createTableKeyNames(stmt *query.CreateTableStmt) (names map[string]string, refs []string, dupRef string, dup error) {
	order := stmt.KeyOrder
	if len(order) == 0 { // a statement not from the parser
		for _, col := range stmt.Columns {
			if col.Unique || col.UniqueName != "" {
				order = append(order, "c:"+col.Name)
			}
		}
		for i := range stmt.UniqueConstraints {
			order = append(order, "u:"+strconv.Itoa(i))
		}
		for i := range stmt.NamedUniqueConstraints {
			order = append(order, "n:"+strconv.Itoa(i))
		}
		for i := range stmt.Indexes {
			order = append(order, "k:"+strconv.Itoa(i))
		}
	}
	type key struct {
		name string
		cols []string
	}
	keyOf := func(ref string) (key, bool) {
		kind, arg, _ := strings.Cut(ref, ":")
		if kind == "c" {
			for _, col := range stmt.Columns {
				if strings.EqualFold(col.Name, arg) {
					return key{col.UniqueName, []string{col.Name}}, true
				}
			}
			return key{}, false
		}
		i, err := strconv.Atoi(arg)
		if err != nil || i < 0 {
			return key{}, false
		}
		switch {
		case kind == "u" && i < len(stmt.UniqueConstraints):
			return key{"", stmt.UniqueConstraints[i]}, true
		case kind == "n" && i < len(stmt.NamedUniqueConstraints):
			return key{stmt.NamedUniqueConstraints[i].Name, stmt.NamedUniqueConstraints[i].Columns}, true
		case kind == "k" && i < len(stmt.Indexes):
			return key{stmt.Indexes[i].Name, stmt.Indexes[i].Columns}, true
		}
		return key{}, false
	}
	used := map[string]bool{"primary": true}
	names = make(map[string]string, len(order))
	refs = make([]string, 0, len(order))
	for _, ref := range order {
		k, ok := keyOf(ref)
		if !ok {
			continue
		}
		if strings.HasPrefix(ref, "c:") {
			ref = "c:" + strings.ToLower(ref[2:])
		}
		refs = append(refs, ref)
		if k.name != "" {
			if used[strings.ToLower(k.name)] && dup == nil {
				dup = fmt.Errorf("Duplicate key name '%s'", k.name) //nolint:staticcheck // MySQL's message (1061)
				dupRef = ref
			}
			used[strings.ToLower(k.name)] = true
			names[ref] = k.name
			continue
		}
		base := "functional_index"
		if len(k.cols) > 0 && !query.IsFunctionalKeyPart(k.cols[0]) {
			base = k.cols[0]
			for _, col := range stmt.Columns { // the column's own spelling, as MySQL names it
				if strings.EqualFold(col.Name, base) {
					base = col.Name
					break
				}
			}
		}
		name := base
		for n := 2; used[strings.ToLower(name)]; n++ {
			name = base + "_" + strconv.Itoa(n)
		}
		used[strings.ToLower(name)] = true
		names[ref] = name
	}
	return names, refs, dupRef, dup
}

// createTableKeyError is the first key error of a CREATE TABLE in
// definition order, as MySQL prepares its keys one by one: a bad prefix
// length (1089) or a key name used before (1061), the name first for a
// key with both.
func createTableKeyError(stmt *query.CreateTableStmt) error {
	err := createTableKeyErrorBefore(stmt)
	if !stmt.MultiplePrimaryKey {
		return err
	}
	if err != nil && keyOrderPosition(stmt, err) < stmt.MultiplePrimaryKeyAt {
		return err // a key before the second primary key fails first
	}
	return query.ErrMultiplePrimaryKey
}

// keyOrderPosition is the KeyOrder position of the key whose error
// createTableKeyErrorBefore returned (keyErrorRef), or len(KeyOrder).
func keyOrderPosition(stmt *query.CreateTableStmt, err error) int {
	ref := keyErrorRef(stmt, err)
	for i, r := range stmt.KeyOrder {
		if strings.HasPrefix(r, "c:") {
			r = "c:" + strings.ToLower(r[2:])
		}
		if r == ref {
			return i
		}
	}
	return len(stmt.KeyOrder)
}

// keyErrorRef is the KeyOrder reference of the key err (from
// createTableKeyErrorBefore) is about.
func keyErrorRef(stmt *query.CreateTableStmt, err error) string {
	if prefixAt, prefixErr := catalog.CreateTableKeyPrefixError(stmt); prefixErr != nil && prefixErr.Error() == err.Error() {
		return "k:" + strconv.Itoa(prefixAt)
	}
	_, _, dupRef, _ := createTableKeyNames(stmt)
	return dupRef
}

// createTableKeyErrorBefore is createTableKeyError without the second
// primary key.
func createTableKeyErrorBefore(stmt *query.CreateTableStmt) error {
	prefixAt, prefixErr := catalog.CreateTableKeyPrefixError(stmt)
	_, refs, dupRef, dupErr := createTableKeyNames(stmt)
	if prefixErr == nil || dupErr == nil {
		if dupErr != nil {
			return dupErr
		}
		return prefixErr
	}
	prefixRef := "k:" + strconv.Itoa(prefixAt)
	for _, r := range refs {
		switch r {
		case dupRef:
			return dupErr
		case prefixRef:
			return prefixErr
		}
	}
	return dupErr
}

// declaredColumnName returns table's column named col (any case) as the
// table declares it, or col: MySQL names keys and lists key parts with
// the column's own spelling (UNIQUE (B) on column b is key b over b).
func (db *DB) declaredColumnName(table, col string) string {
	if t, err := db.catalog.GetTable(table); err == nil {
		for _, c := range t.Columns {
			if strings.EqualFold(c.Name, col) {
				return c.Name
			}
		}
	}
	return col
}

// implicitIndexCoveredBy reports whether an index over cols serves what
// the implicit index named catalogName serves: its columns lead cols.
func (db *DB) implicitIndexCoveredBy(catalogName string, cols []string) bool {
	def, err := db.catalog.GetIndex(catalogName)
	if err != nil || len(def.Columns) > len(cols) {
		return false
	}
	for i, col := range def.Columns {
		if query.IsFunctionalKeyPart(cols[i]) || !strings.EqualFold(col, cols[i]) {
			return false
		}
	}
	return true
}

// foreignKeyIndexNameClash is MySQL's 1061 for the index a CREATE TABLE
// generates for a foreign key: named after its CONSTRAINT or FOREIGN KEY
// index name, it may not be the name of any other key; named after its
// first column, it is made unique among the keys defined before it (a_2)
// but may not be the name of a key defined after it (FOREIGN KEY (a) ...,
// KEY a (c) is "Duplicate key name 'a'"). needs are the generated indexes
// (ForeignKeysWithoutIndex: keys another key covers generate none).
func foreignKeyIndexNameClash(stmt *query.CreateTableStmt, keyNames map[string]string, needs []catalog.ForeignKeyIndexNeed) error {
	if len(stmt.KeyOrder) == 0 {
		return nil
	}
	sameColumns := func(a, b []string) bool {
		if len(a) != len(b) {
			return false
		}
		for i := range a {
			if !strings.EqualFold(a[i], b[i]) {
				return false
			}
		}
		return true
	}
	for _, need := range needs {
		fkAt := -1
		for i, fk := range stmt.ForeignKeys {
			if fk != nil && sameColumns(fk.Columns, need.Columns) {
				fkAt = i // the last foreign key over the columns gets it
			}
		}
		if fkAt < 0 {
			continue
		}
		fk := stmt.ForeignKeys[fkAt]
		explicit := fk.Name != "" || fk.IndexName != ""
		pos := -1
		for q, ref := range stmt.KeyOrder {
			if ref == "f:"+strconv.Itoa(fkAt) {
				pos = q
				break
			}
		}
		if pos < 0 {
			continue
		}
		for q, ref := range stmt.KeyOrder {
			if strings.HasPrefix(ref, "f:") || q < pos && !explicit {
				continue
			}
			if strings.HasPrefix(ref, "c:") {
				ref = "c:" + strings.ToLower(ref[2:])
			}
			if name := keyNames[ref]; name != "" && strings.EqualFold(name, need.Name) {
				return fmt.Errorf("Duplicate key name '%s'", need.Name) //nolint:staticcheck // MySQL's message (1061)
			}
		}
	}
	return nil
}
