package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// orderAlterActions puts the actions of an ALTER TABLE in the order MySQL
// applies them, whatever their written order: DROP INDEX and RENAME INDEX
// act on the table's keys before the statement, column changes come next,
// and the keys and foreign keys the statement adds are built over the
// table's new columns, after its other keys and in statement order. So
// `ADD INDEX (a, c), DROP INDEX a` names the new key a (Phinx writes such
// statements: Passbolt's folders_relations keys were a_3/a_4 where MySQL
// has a/a_3), `ADD KEY (x), CHANGE d x INT` indexes the renamed column,
// `ADD KEY (c), DROP COLUMN c` is 1072, and a DROP INDEX of a key the
// statement itself adds is 1091. A column's UNIQUE attribute (ADD COLUMN,
// MODIFY, CHANGE) is one of the added keys, at its action's place. The
// drops come before the renames, and several renames apply at once
// (`RENAME INDEX a TO b, RENAME INDEX b TO a` swaps): each key first takes
// a temporary name. RENAME TO comes last, as the other actions name the
// table by its old name. Relative order within each group is kept.
func orderAlterActions(actions []*query.AlterTableStmt) []*query.AlterTableStmt {
	var drops, renames, columns, keys, last []*query.AlterTableStmt
	for _, a := range actions {
		switch a.Action {
		case "DROP_INDEX", "DROP_CONSTRAINT":
			// Dropped keys, foreign keys and checks go first: the
			// statement's column changes may touch what they read.
			drops = append(drops, a)
		case "RENAME_INDEX":
			renames = append(renames, a)
		case "ADD_INDEX", "ADD_FULLTEXT", "ADD_CONSTRAINT":
			// A foreign key's generated index takes its place among the
			// added keys; a later key that serves it replaces it.
			keys = append(keys, a)
		case "RENAME_TABLE":
			last = append(last, a)
		case "ADD", "MODIFY", "CHANGE":
			if !a.Column.Unique {
				columns = append(columns, a)
				break
			}
			col := *a
			col.Column.Unique = false
			col.Column.UniqueName = ""
			columns = append(columns, &col)
			keys = append(keys, &query.AlterTableStmt{
				Table:             a.Table,
				Action:            "ADD_INDEX",
				ConstraintType:    "UNIQUE",
				ConstraintName:    a.Column.UniqueName,
				ConstraintColumns: []string{a.Column.Name},
			})
		default:
			columns = append(columns, a)
		}
	}
	if len(renames) > 1 {
		var second []*query.AlterTableStmt
		for i, a := range renames {
			temp := "__cobaltdb_rename_" + strconv.Itoa(i)
			first := *a
			first.NewName = temp
			then := *a
			then.OldName = temp
			renames[i] = &first
			second = append(second, &then)
		}
		renames = append(renames, second...)
	}
	columns = orderColumnActions(columns)
	ordered := make([]*query.AlterTableStmt, 0, len(actions)+len(renames))
	for _, group := range [][]*query.AlterTableStmt{drops, renames, columns, keys, last} {
		ordered = append(ordered, group...)
	}
	return ordered
}

// orderColumnActions orders column actions as MySQL builds the new
// column list: dropped columns go, the others are changed in place
// (MODIFY, CHANGE, RENAME COLUMN), and then added columns and the FIRST /
// AFTER moves of changed ones are placed in statement order
// (mysql_prepare_alter_table's second pass), so `DROP COLUMN a, ADD
// COLUMN a INT` and `ADD COLUMN a INT, RENAME COLUMN a TO x` work and
// `ADD COLUMN e INT FIRST, MODIFY d INT FIRST` leaves d before e (e was
// first). Statements that change the primary key keep their written
// order (DROP PRIMARY KEY before DROP COLUMN of a key column).
func orderColumnActions(actions []*query.AlterTableStmt) []*query.AlterTableStmt {
	var drops, changes, adds, rest []*query.AlterTableStmt
	for _, a := range actions {
		switch a.Action {
		case "DROP_PRIMARY_KEY", "ADD_PRIMARY_KEY":
			return actions
		case "DROP":
			drops = append(drops, a)
		case "MODIFY", "CHANGE":
			if !a.First && a.After == "" {
				changes = append(changes, a)
				break
			}
			change := *a
			change.First, change.After = false, ""
			changes = append(changes, &change)
			adds = append(adds, &query.AlterTableStmt{
				Table:  a.Table,
				Action: "MOVE_COLUMN",
				Column: query.ColumnDef{Name: a.Column.Name},
				First:  a.First,
				After:  a.After,
			})
		case "RENAME_COLUMN":
			changes = append(changes, a)
		case "ADD":
			adds = append(adds, a)
		default:
			rest = append(rest, a)
		}
	}
	changes = renameThroughTemporaryNames(changes)
	out := make([]*query.AlterTableStmt, 0, len(actions)+len(changes))
	for _, group := range [][]*query.AlterTableStmt{drops, changes, adds, rest} {
		out = append(out, group...)
	}
	return out
}

// renameThroughTemporaryNames lets renames take the names other renames
// free (`CHANGE d a INT, CHANGE a x INT`, swaps): MySQL builds the new
// column list at once, while the actions run one by one. When a rename's
// new name is another rename's old one, every renaming action first
// renames its column to a temporary name and then runs from it.
func renameThroughTemporaryNames(changes []*query.AlterTableStmt) []*query.AlterTableStmt {
	renameOf := func(a *query.AlterTableStmt) (string, string, bool) {
		switch a.Action {
		case "CHANGE":
			return a.OldName, a.Column.Name, !strings.EqualFold(a.OldName, a.Column.Name)
		case "RENAME_COLUMN":
			return a.OldName, a.NewName, !strings.EqualFold(a.OldName, a.NewName)
		}
		return "", "", false
	}
	sources := map[string]bool{}
	for _, a := range changes {
		if old, _, ok := renameOf(a); ok {
			sources[strings.ToLower(old)] = true
		}
	}
	collide := false
	for _, a := range changes {
		if _, name, ok := renameOf(a); ok && sources[strings.ToLower(name)] {
			collide = true
		}
	}
	if !collide {
		return changes
	}
	var first, then []*query.AlterTableStmt
	for i, a := range changes {
		old, _, ok := renameOf(a)
		if !ok {
			then = append(then, a)
			continue
		}
		temp := "__cobaltdb_column_" + strconv.Itoa(i)
		first = append(first, &query.AlterTableStmt{Table: a.Table, Action: "RENAME_COLUMN", OldName: old, NewName: temp})
		from := *a
		from.OldName = temp
		then = append(then, &from)
	}
	return append(first, then...)
}

// checkAlterColumnActions gives an ALTER TABLE's errors about its
// columns, keys and checks in MySQL's order (mysql_prepare_alter_table),
// before anything runs:
//   - a DROP CHECK or ALTER CHECK of a check the table lacks or the
//     statement drops: 3821;
//   - a dropped or renamed column a kept generated column reads, a
//     changed STORED status (`Catalog.AlterGeneratedColumnError`): 3108,
//     3106;
//   - in statement order, a MODIFY/CHANGE of a column the table lacks
//     (dropped, or changed already) and an AFTER naming no column of the
//     new list built so far (renamed or dropped columns leave it, added
//     ones join it in order, the column itself is not in it): 1054;
//   - ALTER COLUMN and RENAME COLUMN of such a column (or one a
//     MODIFY/CHANGE or an earlier one changes): 1054;
//   - DROP COLUMN, DROP INDEX and DROP FOREIGN KEY of what the table
//     lacks (or the statement drops twice), together in statement order:
//     1091.
func (db *DB) checkAlterColumnActions(table string, actions []*query.AlterTableStmt) error {
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return nil // the actions report it
	}
	checkDropped := map[string]bool{}
	for _, a := range actions {
		if a.Action == "DROP_CONSTRAINT" && a.ConstraintType == "CHECK" {
			checkDropped[strings.ToLower(a.ConstraintName)] = true
		}
	}
	for _, a := range actions {
		switch {
		case a.Action == "DROP_CONSTRAINT" && a.ConstraintType == "CHECK":
			if !db.catalog.HasTableCheck(table, a.ConstraintName) {
				return fmt.Errorf("Check constraint '%s' is not found in the table.", a.ConstraintName) //nolint:staticcheck // MySQL's message (3821)
			}
		case a.Action == "ALTER_CHECK":
			if checkDropped[strings.ToLower(a.ConstraintName)] || !db.catalog.HasTableCheck(table, a.ConstraintName) {
				return fmt.Errorf("Check constraint '%s' is not found in the table.", a.ConstraintName) //nolint:staticcheck // MySQL's message (3821)
			}
		}
	}
	if err := db.catalog.AlterGeneratedColumnError(table, actions); err != nil {
		return err // 3108/3106, as MySQL walks the columns
	}
	exists := map[string]bool{}
	for _, col := range def.Columns {
		exists[strings.ToLower(col.Name)] = true
	}
	dropped := map[string]bool{}
	renamed := map[string]string{} // RENAME COLUMN and CHANGE, old -> new
	for _, a := range actions {
		switch a.Action {
		case "DROP":
			name := a.Column.Name
			if name == "" {
				name = a.NewName
			}
			dropped[strings.ToLower(name)] = true
		case "CHANGE":
			renamed[strings.ToLower(a.OldName)] = a.Column.Name
		case "RENAME_COLUMN":
			renamed[strings.ToLower(a.OldName)] = a.NewName
		}
	}
	unknown := func(name string) error {
		return fmt.Errorf("Unknown column '%s' in '%s'", name, table) //nolint:staticcheck // MySQL's message (1054)
	}
	// The new column list: the table's columns that stay, by their new
	// names, then the added columns as they are met.
	list := map[string]int{}
	for _, col := range def.Columns {
		lower := strings.ToLower(col.Name)
		if col.Hidden || dropped[lower] {
			continue
		}
		name := col.Name
		if n, ok := renamed[lower]; ok {
			name = n
		}
		list[strings.ToLower(name)]++
	}
	changed := map[string]bool{}
	for _, a := range actions {
		var own string
		switch a.Action {
		case "MODIFY", "CHANGE":
			old := a.Column.Name
			if a.Action == "CHANGE" {
				old = a.OldName
			}
			lower := strings.ToLower(old)
			if !exists[lower] || dropped[lower] || changed[lower] {
				return unknown(old)
			}
			changed[lower] = true
			own = strings.ToLower(a.Column.Name)
		case "ADD":
			if a.Column.Name == "" {
				continue
			}
		default:
			continue
		}
		if a.After != "" {
			after := strings.ToLower(a.After)
			n := list[after]
			if after == own {
				n-- // a column is placed after another one
			}
			if n <= 0 {
				return unknown(a.After)
			}
		}
		if a.Action == "ADD" {
			list[strings.ToLower(a.Column.Name)]++
		}
	}
	for _, a := range actions {
		switch a.Action {
		case "RENAME_COLUMN", "SET_DEFAULT", "DROP_DEFAULT", "SET_VISIBILITY":
		default:
			continue
		}
		lower := strings.ToLower(a.OldName)
		if !exists[lower] || dropped[lower] || changed[lower] {
			return unknown(a.OldName)
		}
		changed[lower] = true
	}
	droppedSeen, keyDropped, fkDropped := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, a := range actions {
		var name string
		var missing bool
		switch {
		case a.Action == "DROP":
			name = a.Column.Name
			if name == "" {
				name = a.NewName
			}
			lower := strings.ToLower(name)
			missing = !exists[lower] || droppedSeen[lower]
			droppedSeen[lower] = true
		case a.Action == "DROP_INDEX":
			name = a.ConstraintName
			lower := strings.ToLower(name)
			missing = keyDropped[lower] || lower != "primary" && !db.keyOnTable(table, name)
			keyDropped[lower] = true
		case a.Action == "DROP_CONSTRAINT" && a.ConstraintType == "FOREIGN KEY":
			name = a.ConstraintName
			lower := strings.ToLower(name)
			missing = fkDropped[lower] || !db.foreignKeyOnTable(def, name)
			fkDropped[lower] = true
		default:
			continue
		}
		if missing {
			return fmt.Errorf("Can't DROP '%s'; check that column/key exists", name) //nolint:staticcheck // MySQL's message (1091)
		}
	}
	return nil
}

// alterCopyPhaseError reports whether an ALTER TABLE action's error is
// one MySQL meets only while copying the rows (a value the new
// definition refuses, a duplicate key, a NULL for a NOT NULL column, a
// violated CHECK), after it resolved added CHECKs and refused a copy
// renaming a foreign key's column; with copy, also a foreign key's
// incompatible column types (3780), which come after that refusal.
func alterCopyPhaseError(err error, copy bool) bool {
	var dup *catalog.DuplicateKeyError
	var chk *catalog.CheckError
	if errors.As(err, &dup) || errors.As(err, &chk) {
		return true
	}
	msg := err.Error()
	if strings.Contains(msg, " at row ") || strings.Contains(msg, "Duplicate entry") || strings.Contains(msg, "cannot be null") || strings.Contains(msg, "is violated") {
		return true
	}
	return copy && strings.Contains(msg, "are incompatible")
}

// droppedForeignKeyColumn returns MySQL's 1828 for a column the actions
// drop that a foreign key of the table needs, other than the keys the
// statement drops, before the actions run (MySQL reports it ahead of
// missing drop targets, key columns and defaults). A key referencing the
// table (1829) is met as the column is dropped.
func (db *DB) droppedForeignKeyColumn(table string, actions []*query.AlterTableStmt) error {
	var except map[string]bool
	for _, a := range actions {
		if a.Action == "DROP_CONSTRAINT" && a.ConstraintName != "" {
			if except == nil {
				except = map[string]bool{}
			}
			except[strings.ToLower(a.ConstraintName)] = true
		}
	}
	for _, a := range actions {
		if a.Action != "DROP" {
			continue
		}
		name := a.Column.Name
		if name == "" {
			name = a.NewName
		}
		if err := db.catalog.OwnColumnForeignKeyError(table, name, except); err != nil {
			return err
		}
	}
	return nil
}

// alterReaddedKey binds, for an ALTER TABLE that drops a column and adds
// one of the same name, the indexes over the dropped column (by lower
// name; nil until the drop runs), made again over the added one.
type alterReaddedKey struct{}

// readdedColumns lists the columns the actions drop and add again, nil
// when there are none.
func readdedColumns(actions []*query.AlterTableStmt) map[string][]*query.CreateIndexStmt {
	added := map[string]bool{}
	for _, a := range actions {
		if a.Action == "ADD" && a.Column.Name != "" {
			added[strings.ToLower(a.Column.Name)] = true
		}
	}
	var out map[string][]*query.CreateIndexStmt
	for _, a := range actions {
		if a.Action != "DROP" {
			continue
		}
		name := a.Column.Name
		if name == "" {
			name = a.NewName
		}
		if added[strings.ToLower(name)] {
			if out == nil {
				out = map[string][]*query.CreateIndexStmt{}
			}
			out[strings.ToLower(name)] = nil
		}
	}
	return out
}

// dropGeneratedFirst runs an ALTER TABLE's drops of generated columns
// before its other drops, so `DROP COLUMN a, DROP COLUMN g` drops g (which
// reads a) first: MySQL drops them together.
func (db *DB) dropGeneratedFirst(table string, actions []*query.AlterTableStmt) []*query.AlterTableStmt {
	first := -1
	var gen, other []*query.AlterTableStmt
	for i, a := range actions {
		if a.Action != "DROP" {
			continue
		}
		if first < 0 {
			first = i
		}
		if db.generatedKind(table, droppedColumnName(a)) != "" {
			gen = append(gen, a)
		} else {
			other = append(other, a)
		}
	}
	if len(gen) == 0 || len(other) == 0 {
		return actions
	}
	drops := append(gen, other...)
	out := make([]*query.AlterTableStmt, 0, len(actions))
	k := 0
	for _, a := range actions {
		if a.Action == "DROP" {
			out = append(out, drops[k])
			k++
			continue
		}
		out = append(out, a)
	}
	return out
}

// droppedIndexUnserved returns MySQL's 1553 for a DROP INDEX of an index
// a foreign key needs when no other action of the statement can give the
// key an index (adding one its columns lead, or dropping the key): MySQL
// refuses it before types, defaults and CHECK expressions. Drops another
// action may serve are judged once every action ran
// (alterForeignKeyCheck.finish).
func (db *DB) droppedIndexUnserved(table string, actions []*query.AlterTableStmt) error {
	droppedFKs := map[string]bool{}
	for _, a := range actions {
		if a.Action == "DROP_CONSTRAINT" && a.ConstraintName != "" {
			droppedFKs[strings.ToLower(a.ConstraintName)] = true
		}
	}
	serves := func(fkCols []string) bool {
		for _, a := range actions {
			var key []string
			switch a.Action {
			case "ADD_INDEX", "ADD_PRIMARY_KEY":
				key = a.ConstraintColumns
			case "ADD_CONSTRAINT":
				if a.ForeignKey != nil {
					key = a.ForeignKey.Columns
				} else if a.ConstraintCheck == nil {
					key = a.ConstraintColumns
				}
			case "ADD", "MODIFY", "CHANGE":
				if a.Column.Unique || a.Column.PrimaryKey {
					key = []string{a.Column.Name}
				}
			}
			if len(key) >= len(fkCols) {
				lead := true
				for i, col := range fkCols {
					if !strings.EqualFold(key[i], col) {
						lead = false
						break
					}
				}
				if lead {
					return true
				}
			}
		}
		return false
	}
	for _, a := range actions {
		if a.Action != "DROP_INDEX" || db.fullTextIndexOnTable(table, a.ConstraintName) != "" {
			continue
		}
		name, ok := db.indexToDrop(table, a.ConstraintName)
		if !ok {
			continue
		}
		names, columns := db.catalog.ForeignKeysNeedingIndex(name)
		for i, fkName := range names {
			if !droppedFKs[strings.ToLower(fkName)] && !serves(columns[i]) {
				return foreignKeyIndexDropError(a.ConstraintName)
			}
		}
	}
	return nil
}

// checkAddedCheckColumns gives MySQL's 1054 for an ALTER TABLE's ADD
// CHECK naming a column the table lacks once the statement's column
// actions are applied (dropped, or renamed by CHANGE/RENAME COLUMN;
// added columns count). MySQL refuses it when it prepares the statement,
// after the other name checks and before any row is converted, so a
// MODIFY whose conversion would fail does not report first. Unnamed
// checks are named as MySQL names them: past the highest <t>_chk_N the
// statement keeps, in statement order.
func (db *DB) checkAddedCheckColumns(table string, actions []*query.AlterTableStmt) error {
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return nil
	}
	dropped := map[string]bool{}
	renamed := map[string]string{}
	checksDropped := map[string]bool{}
	var added []catalog.ColumnDef
	hasCheck := false
	for _, a := range actions {
		switch a.Action {
		case "DROP":
			name := a.Column.Name
			if name == "" {
				name = a.NewName
			}
			dropped[strings.ToLower(name)] = true
		case "CHANGE":
			renamed[strings.ToLower(a.OldName)] = a.Column.Name
		case "RENAME_COLUMN":
			renamed[strings.ToLower(a.OldName)] = a.NewName
		case "ADD":
			if a.Column.Name != "" {
				added = append(added, catalog.ColumnDef{Name: a.Column.Name})
			}
		case "DROP_CONSTRAINT":
			if a.ConstraintType == "CHECK" {
				checksDropped[strings.ToLower(a.ConstraintName)] = true
			}
		case "ADD_CONSTRAINT":
			hasCheck = hasCheck || a.ConstraintCheck != nil
		}
	}
	if !hasCheck {
		return nil
	}
	var cols []catalog.ColumnDef
	for _, col := range def.Columns {
		lower := strings.ToLower(col.Name)
		if col.Hidden || dropped[lower] {
			continue
		}
		name := col.Name
		if n, ok := renamed[lower]; ok {
			name = n
		}
		cols = append(cols, catalog.ColumnDef{Name: name})
	}
	cols = append(cols, added...)
	next := db.catalog.HighestCheckNumber(table, checksDropped)
	for _, a := range actions {
		if a.Action != "ADD_CONSTRAINT" || a.ConstraintCheck == nil {
			continue
		}
		name := a.ConstraintName
		if name == "" {
			next++
			name = fmt.Sprintf("%s_chk_%d", catalog.GivenTableName(def.Name), next)
		}
		if bad := catalog.UnknownColumnIn(a.ConstraintCheck, cols); bad != "" {
			return fmt.Errorf("Unknown column '%s' in 'check constraint %s expression'", bad, name) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	return nil
}

// foreignKeyOnTable reports a foreign key of def known by name (its
// name, or the t_ibfk_N name SHOW CREATE TABLE gives an unnamed one).
func (db *DB) foreignKeyOnTable(def *catalog.TableDef, name string) bool {
	for _, fkName := range catalog.ForeignKeyNames(def) {
		if strings.EqualFold(fkName, name) {
			return true
		}
	}
	return false
}

// keyOnTable reports table's key (index, full-text or vector index) of
// in-table name name.
func (db *DB) keyOnTable(table, name string) bool {
	if db.fullTextIndexOnTable(table, name) != "" {
		return true
	}
	resolved := db.indexNameOnTable(table, name)
	if idx, err := db.catalog.GetVectorIndex(resolved); err == nil && strings.EqualFold(idx.TableName, table) {
		return true
	}
	idx, err := db.catalog.GetIndex(resolved)
	return err == nil && strings.EqualFold(idx.TableName, table) && !idx.Hidden
}

// constraintIndex resolves a generic DROP CONSTRAINT during both ALTER
// planning and execution. Foreign keys and checks take precedence over a
// namesake UNIQUE key and are dropped by the catalog instead.
func (db *DB) constraintIndex(def *catalog.TableDef, name string) (string, error) {
	if db.foreignKeyOnTable(def, name) || db.catalog.HasTableCheck(def.Name, name) {
		return "", nil
	}
	for _, idx := range db.catalog.GetTableIndexes(def.Name) {
		if idx.Unique && strings.EqualFold(idx.DisplayName(), name) {
			return idx.Name, nil
		}
	}
	return "", fmt.Errorf("Constraint '%s' does not exist.", name) //nolint:staticcheck // MySQL's message (3940)
}

// checkAlterAddedNames gives MySQL's errors of an ALTER TABLE's new
// definition before any row is copied (a MODIFY's 1366 comes after): a
// column name the new column list repeats (1060), then, key by key in
// statement order, an added key's explicit name another key has (1061)
// or a column it names the new table lacks (1072).
func (db *DB) checkAlterAddedNames(table string, actions []*query.AlterTableStmt) error {
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return nil
	}
	dropped, renamed := map[string]bool{}, map[string]string{}
	var added []string
	for _, a := range actions {
		switch a.Action {
		case "DROP":
			name := a.Column.Name
			if name == "" {
				name = a.NewName
			}
			dropped[strings.ToLower(name)] = true
		case "CHANGE":
			renamed[strings.ToLower(a.OldName)] = a.Column.Name
		case "RENAME_COLUMN":
			renamed[strings.ToLower(a.OldName)] = a.NewName
		case "ADD":
			added = append(added, a.Column.Name)
		}
	}
	cols := map[string]bool{}
	var final []string
	for _, col := range def.Columns {
		if col.Hidden || dropped[strings.ToLower(col.Name)] {
			continue
		}
		name := col.Name
		if n, ok := renamed[strings.ToLower(name)]; ok {
			name = n
		}
		final = append(final, name)
	}
	final = append(final, added...)
	for _, name := range final {
		if cols[strings.ToLower(name)] {
			return fmt.Errorf("Duplicate column name '%s'", name) //nolint:staticcheck // MySQL's message (1060)
		}
		cols[strings.ToLower(name)] = true
	}
	gone, taken := map[string]bool{}, map[string]bool{}
	// A key whose columns the statement all drops goes with them, and its
	// name is free for an added key.
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if idx.Hidden || len(idx.Columns) == 0 {
			continue
		}
		all := true
		for _, col := range idx.Columns {
			if !dropped[strings.ToLower(col)] {
				all = false
				break
			}
		}
		if all {
			gone[strings.ToLower(idx.DisplayName())] = true
		}
	}
	for _, a := range actions {
		switch a.Action {
		case "DROP_INDEX":
			gone[strings.ToLower(a.ConstraintName)] = true
		case "DROP_CONSTRAINT":
			if a.ConstraintType == "" {
				// Execution reports a missing constraint in action order.
				if idx, _ := db.constraintIndex(def, a.ConstraintName); idx != "" {
					gone[strings.ToLower(a.ConstraintName)] = true
				}
			}
		case "RENAME_INDEX":
			if !strings.EqualFold(a.OldName, a.NewName) {
				gone[strings.ToLower(a.OldName)] = true // a_2 TO a_2 keeps its name
			}
		}
	}
	// The existing keys come first in MySQL's key list: a RENAME INDEX
	// to a name another key keeps (or another rename takes) is 1061
	// before the added keys' errors.
	for _, a := range actions {
		if a.Action != "RENAME_INDEX" || strings.EqualFold(a.OldName, a.NewName) {
			continue
		}
		lower := strings.ToLower(a.NewName)
		if taken[lower] || !gone[lower] && db.keyOnTable(table, a.NewName) {
			return fmt.Errorf("Duplicate key name '%s'", a.NewName) //nolint:staticcheck // MySQL's message (1061)
		}
		taken[lower] = true
	}
	hasPK := len(def.PrimaryKey) > 0
	for _, a := range actions {
		if a.Action == "DROP_PRIMARY_KEY" {
			hasPK = false
		}
	}
	for _, a := range actions {
		if a.Action == "ADD_CONSTRAINT" && a.ForeignKey != nil {
			// A foreign key's columns are a key's in MySQL's key list:
			// 1072 before a CHECK's 1054.
			for _, col := range a.ForeignKey.Columns {
				if !cols[strings.ToLower(col)] {
					return fmt.Errorf("Key column '%s' doesn't exist in table", col) //nolint:staticcheck // MySQL's message (1072)
				}
			}
			continue
		}
		if a.Action == "ADD_PRIMARY_KEY" || (a.Action == "ADD" && a.Column.PrimaryKey) {
			// A second primary key is 1068 where MySQL's key loop meets it.
			if hasPK {
				return query.ErrMultiplePrimaryKey
			}
			hasPK = true
		}
		if a.Action == "ADD_PRIMARY_KEY" {
			for _, col := range a.ConstraintColumns {
				if !query.IsFunctionalKeyPart(col) && !cols[strings.ToLower(col)] {
					return fmt.Errorf("Key column '%s' doesn't exist in table", col) //nolint:staticcheck // MySQL's message (1072)
				}
			}
			if err := db.catalog.LOBKeyPartError(table, a.ConstraintColumns, a.ConstraintColumnOptions); err != nil {
				return err
			}
			continue
		}
		if a.Action != "ADD_INDEX" && a.Action != "ADD_FULLTEXT" {
			continue
		}
		if name := a.ConstraintName; name != "" {
			lower := strings.ToLower(name)
			// A new key covering the generated FK index may reuse its
			// name, as in a single-action ALTER.
			conflict := !gone[lower] && db.keyOnTable(table, name)
			if conflict && a.Action == "ADD_INDEX" && !a.Spatial {
				existing := db.indexNameOnTable(table, name)
				conflict = !db.catalog.ImplicitIndexCoveredBy(existing, a.ConstraintColumns, a.ConstraintColumnOptions)
			}
			if taken[lower] || conflict {
				return fmt.Errorf("Duplicate key name '%s'", name) //nolint:staticcheck // MySQL's message (1061)
			}
			taken[lower] = true
		}
		for _, col := range a.ConstraintColumns {
			if query.IsFunctionalKeyPart(col) {
				continue
			}
			if !cols[strings.ToLower(col)] {
				return fmt.Errorf("Key column '%s' doesn't exist in table", col) //nolint:staticcheck // MySQL's message (1072)
			}
		}
		if a.Action == "ADD_INDEX" && !a.Spatial {
			// A whole TEXT/BLOB column (1170) in the same loop.
			if err := db.catalog.LOBKeyPartError(table, a.ConstraintColumns, a.ConstraintColumnOptions); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkAlterKeyNames gives MySQL's 1176 for a RENAME INDEX or ALTER INDEX
// of an ALTER TABLE naming a key the table lacks, drops in the statement
// or renames in an earlier RENAME INDEX, before the statement copies any
// row (1366 of a MODIFY) or names its added keys (1061): MySQL finds them
// while it prepares the new definition, RENAME INDEX first. A DROP INDEX
// of a missing key is left to its 1091, which MySQL reports first.
func (db *DB) checkAlterKeyNames(table string, actions []*query.AlterTableStmt) error {
	onTable := func(name string) bool { return db.keyOnTable(table, name) }
	gone := map[string]bool{}
	for _, a := range actions {
		if a.Action != "DROP_INDEX" {
			continue
		}
		if !onTable(a.ConstraintName) {
			return nil // DROP INDEX's 1091 comes first
		}
		gone[strings.ToLower(a.ConstraintName)] = true
	}
	droppedCols := map[string]bool{}
	for _, a := range actions {
		if a.Action == "DROP" {
			name := a.Column.Name
			if name == "" {
				name = a.NewName
			}
			droppedCols[strings.ToLower(name)] = true
		}
	}
	exists := func(name string) bool {
		if gone[strings.ToLower(name)] || !onTable(name) {
			return false
		}
		// A key whose columns DROP COLUMN all drops goes with them.
		if idx, err := db.catalog.GetIndex(db.indexNameOnTable(table, name)); err == nil && len(idx.Columns) > 0 && len(droppedCols) > 0 {
			for _, col := range idx.Columns {
				if !droppedCols[strings.ToLower(col)] {
					return true
				}
			}
			return false
		}
		return true
	}
	for _, kind := range []string{"RENAME_INDEX", "INDEX_VISIBILITY"} {
		for _, a := range actions {
			if a.Action != kind || strings.EqualFold(a.OldName, "primary") {
				continue
			}
			if !exists(a.OldName) {
				return fmt.Errorf("Key '%s' doesn't exist in table '%s'", a.OldName, table) //nolint:staticcheck // MySQL's message (1176)
			}
			if kind == "RENAME_INDEX" {
				gone[strings.ToLower(a.OldName)] = true
			}
		}
	}
	return nil
}

// checkCopyAlgorithm gives MySQL's answers to an ALTER TABLE's algorithm
// and its foreign keys: ADD FOREIGN KEY with ALGORITHM=INPLACE needs
// foreign key checks off (1846); with ALGORITHM=COPY, or ADD FOREIGN KEY
// while checks are on, a column a foreign key uses cannot be renamed
// (1846) and MODIFY/CHANGE are marked for the catalog's data change check
// (1832/1833, `query.AlterTableStmt.CopyAlgorithm`).
// alterCopyDecision is what makes InnoDB copy the table for actions:
// copies for STORED columns, type changes, enforced CHECKs and VIRTUAL
// columns among other actions; addsForeignKey and the ALGORITHM clause
// decide the rest (checkCopyAlgorithm, alterCopies).
func (db *DB) alterCopyDecision(table string, actions []*query.AlterTableStmt) (copies, addsForeignKey bool, algorithm string) {
	addVirtual, dropVirtual, plainAdds, plainDrops, renames, inplace, others := 0, 0, 0, 0, 0, 0, 0
	for _, a := range actions {
		switch {
		case a.Action == "KEYS_HINT":
		case a.Action == "ADD" && a.Column.Generated != nil:
			if a.Column.GeneratedStored {
				copies = true // a STORED column is computed by copying the table
			} else {
				addVirtual++
			}
		case a.Action == "ADD":
			plainAdds++ // INSTANT on a table with rows, wherever it goes
		case a.Action == "DROP":
			switch {
			case db.virtualColumn(table, a):
				dropVirtual++
			case db.columnIndexed(table, droppedColumnName(a)):
				others++ // its indexes change, which INSTANT does not take
			default:
				plainDrops++
			}
		case a.Action == "MODIFY" || a.Action == "CHANGE":
			// A generated column changed, or an ordinary one made STORED
			// (one becoming VIRTUAL is 3106 first).
			name := a.Column.Name
			if a.Action == "CHANGE" {
				name = a.OldName
			}
			if db.generatedKind(table, name) != "" || a.Column.Generated != nil && a.Column.GeneratedStored {
				copies = true
			}
			others++
		case a.Action == "RENAME_COLUMN":
			renames++
		case a.Action == "SET_VISIBILITY" || a.Action == "SET_DEFAULT" || a.Action == "DROP_DEFAULT":
			// INSTANT takes them with VIRTUAL columns added or dropped
		case db.inplaceWithVirtualColumns(table, a):
			inplace++
		default:
			others++
		}
		switch {
		case a.Action == "KEYS_HINT" && a.Algorithm != "":
			algorithm = a.Algorithm
		case a.Action == "ADD_CONSTRAINT" && a.ForeignKey != nil:
			addsForeignKey = true
		case a.Action == "ADD_CONSTRAINT" && a.ConstraintType == "CHECK" && !a.ConstraintNotEnforced:
			copies = true // an enforced CHECK is validated by copying the table
		case a.Action == "MODIFY" && a.Column.SQLType != "":
			copies = copies || db.catalog.ColumnTypeRebuilds(table, a.Column.Name, a.Column.SQLType)
		case a.Action == "CHANGE" && a.Column.SQLType != "":
			copies = copies || db.catalog.ColumnTypeRebuilds(table, a.OldName, a.Column.SQLType)
		}
	}
	// Adding or dropping a VIRTUAL column with other actions is a copy,
	// unless INSTANT or INPLACE takes them all: MySQL 8.4's answers for a
	// table with rows. INSTANT takes columns added or dropped (but not a
	// VIRTUAL column dropped while ordinary ones are only added), renames
	// next to ordinary columns, and column visibility and default
	// changes; INPLACE takes non-unique indexes and CHECKs that need no
	// validation, but not next to ordinary columns.
	plain := plainAdds + plainDrops
	if addVirtual+dropVirtual > 0 && (others > 0 || renames > 0 && plain == 0 ||
		dropVirtual > 0 && plainAdds > 0 && plainDrops == 0 || inplace > 0 && plain > 0) {
		copies = true
	}
	return copies, addsForeignKey, algorithm
}

// alterCopies reports whether MySQL runs actions by copying the table,
// which its OK packet reports as the rows copied.
func (db *DB) alterCopies(table string, actions []*query.AlterTableStmt) bool {
	copies, addsForeignKey, algorithm := db.alterCopyDecision(table, actions)
	if algorithm == "COPY" {
		return true
	}
	if algorithm == "INPLACE" {
		return false
	}
	addsKey, dropsKey := false, false
	for _, a := range actions {
		if a.Action == "CONVERT_CHARSET" || a.Reorder {
			copies = true
		}
		addsKey = addsKey || a.Action == "ADD_PRIMARY_KEY"
		dropsKey = dropsKey || a.Action == "DROP_PRIMARY_KEY"
	}
	if dropsKey && !addsKey {
		copies = true // InnoDB drops a primary key alone only by copying the table
	}
	return copies || addsForeignKey && !db.catalog.ForeignKeyChecksOff()
}

func (db *DB) checkCopyAlgorithm(table string, actions []*query.AlterTableStmt) error {
	copies, addsForeignKey, algorithm := db.alterCopyDecision(table, actions)
	checks := !db.catalog.ForeignKeyChecksOff()
	if algorithm == "INPLACE" && addsForeignKey && checks {
		return errors.New("ALGORITHM=INPLACE is not supported. Reason: Adding foreign keys needs foreign_key_checks=OFF. Try ALGORITHM=COPY.") //nolint:staticcheck // MySQL's message (1846)
	}
	if algorithm != "COPY" && !(algorithm != "INPLACE" && (copies || addsForeignKey && checks)) {
		return nil
	}
	dropped := map[string]bool{}
	for _, a := range actions {
		if a.Action == "DROP_CONSTRAINT" && a.ConstraintType != "CHECK" {
			dropped[strings.ToLower(a.ConstraintName)] = true // its columns may be renamed
		}
	}
	for _, a := range actions {
		renamed := ""
		switch a.Action {
		case "CHANGE":
			if a.Column.Name != "" && !strings.EqualFold(a.Column.Name, a.OldName) {
				renamed = a.OldName
			}
		case "RENAME_COLUMN":
			renamed = a.OldName
		}
		if renamed != "" && db.catalog.ColumnInForeignKey(table, renamed, dropped) {
			return errors.New("ALGORITHM=COPY is not supported. Reason: Columns participating in a foreign key are renamed. Try ALGORITHM=INPLACE.") //nolint:staticcheck // MySQL's message (1846)
		}
	}
	for _, a := range actions {
		if a.Action == "MODIFY" || a.Action == "CHANGE" || a.Action == "ADD" {
			a.CopyAlgorithm = true
		}
	}
	return nil
}

// inplaceWithVirtualColumns reports whether InnoDB runs action in place
// next to VIRTUAL columns added or dropped: a non-unique ordinary index
// added or dropped, or a CHECK dropped, added NOT ENFORCED or made NOT
// ENFORCED.
func (db *DB) inplaceWithVirtualColumns(table string, a *query.AlterTableStmt) bool {
	switch a.Action {
	case "ADD_INDEX":
		return a.ConstraintType == "INDEX" && !a.Spatial
	case "DROP_INDEX":
		name, ok := db.indexToDrop(table, a.ConstraintName)
		if !ok {
			return false
		}
		idx, err := db.catalog.GetIndex(name)
		return err == nil && !idx.Unique && !idx.Spatial
	case "ADD_CONSTRAINT":
		return a.ConstraintType == "CHECK" && a.ConstraintNotEnforced
	case "ALTER_CHECK":
		return a.ConstraintNotEnforced
	case "DROP_CONSTRAINT":
		return db.dropsCheck(table, a)
	}
	return false
}

// columnIndexed reports whether an index of table has column.
func (db *DB) columnIndexed(table, column string) bool {
	for _, idx := range db.catalog.GetTableIndexes(table) {
		for _, c := range idx.Columns {
			if strings.EqualFold(c, column) {
				return true
			}
		}
	}
	return false
}

// dropsCheck reports whether a DROP_CONSTRAINT action drops a CHECK (DROP
// CHECK, or DROP CONSTRAINT of a name no foreign key or index has).
func (db *DB) dropsCheck(table string, a *query.AlterTableStmt) bool {
	if a.ConstraintType != "" {
		return a.ConstraintType == "CHECK"
	}
	if def, err := db.catalog.GetTable(table); err == nil {
		for _, fk := range def.ForeignKeys {
			if strings.EqualFold(fk.Name, a.ConstraintName) {
				return false
			}
		}
	}
	return !db.tableHasIndexNamed(table, a.ConstraintName)
}

// virtualColumn reports whether a DROP action drops a VIRTUAL generated
// column of table.
func (db *DB) virtualColumn(table string, a *query.AlterTableStmt) bool {
	return db.generatedKind(table, droppedColumnName(a)) == "VIRTUAL"
}

// droppedColumnName is the column a DROP action names.
func droppedColumnName(a *query.AlterTableStmt) string {
	if a.Column.Name != "" {
		return a.Column.Name
	}
	return a.NewName
}

// generatedKind is VIRTUAL or STORED for a generated column of table,
// else "".
func (db *DB) generatedKind(table, column string) string {
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return ""
	}
	for _, col := range def.Columns {
		if strings.EqualFold(col.Name, column) && col.Generated != "" {
			if strings.EqualFold(col.GeneratedKind, "STORED") {
				return "STORED"
			}
			return "VIRTUAL"
		}
	}
	return ""
}

// dropRepeatedCheckDrops leaves out a DROP CHECK (or DROP CONSTRAINT of a
// CHECK) of a name an earlier action of the statement drops: MySQL drops
// the check once, while a repeated DROP FOREIGN KEY or DROP INDEX is 1091.
func (db *DB) dropRepeatedCheckDrops(table string, actions []*query.AlterTableStmt) []*query.AlterTableStmt {
	var fkNames map[string]bool
	isCheck := func(a *query.AlterTableStmt) bool {
		if a.ConstraintType == "CHECK" {
			return true
		}
		if a.ConstraintType != "" {
			return false
		}
		if fkNames == nil {
			fkNames = map[string]bool{}
			if def, err := db.catalog.GetTable(table); err == nil {
				for _, fk := range def.ForeignKeys {
					fkNames[strings.ToLower(fk.Name)] = true
				}
			}
		}
		return !fkNames[strings.ToLower(a.ConstraintName)] && !db.tableHasIndexNamed(table, a.ConstraintName)
	}
	dropped := map[string]bool{}
	out := actions[:0:0]
	for _, a := range actions {
		if a.Action == "DROP_CONSTRAINT" && isCheck(a) {
			name := strings.ToLower(a.ConstraintName)
			if dropped[name] {
				continue
			}
			dropped[name] = true
		}
		out = append(out, a)
	}
	return out
}

// tableHasIndexNamed reports an index of table shown as name.
func (db *DB) tableHasIndexNamed(table, name string) bool {
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if strings.EqualFold(idx.DisplayName(), name) {
			return true
		}
	}
	return false
}

// alterForeignKeyCheck defers the foreign key check of a multi-action
// ALTER TABLE's DROP INDEX: MySQL checks the foreign keys once the
// statement's keys are in place, so `DROP INDEX k, ADD INDEX (fk_col)` is
// allowed while `DROP INDEX k` alone is 1553.
type alterForeignKeyCheck struct {
	table string
	// implicit holds the table's implicit foreign key indexes before the
	// statement: one made during it (ADD COLUMN indexes foreign keys
	// again) does not stand in for a dropped key, as MySQL makes none.
	implicit map[string]bool
	// dropped lists the dropped keys a foreign key needed, as written.
	dropped []string
	// added holds the columns of the foreign keys the statement adds:
	// their generated indexes may serve the keys whose index it dropped.
	added [][]string
	// mayServe: the statement adds a key or drops a constraint, so a
	// dropped key a foreign key needs is judged once every action ran;
	// otherwise it is refused at once (MySQL's 1553 comes before a
	// MODIFY's 1067).
	mayServe bool
}

// alterMayServeForeignKey reports whether an action can give a foreign
// key another index or remove its need for one.
func alterMayServeForeignKey(a *query.AlterTableStmt) bool {
	switch a.Action {
	case "ADD_INDEX", "ADD_CONSTRAINT", "ADD_PRIMARY_KEY", "DROP_CONSTRAINT", "DROP", "ADD_FULLTEXT", "RENAME_INDEX":
		return true
	case "ADD", "MODIFY", "CHANGE":
		return a.Column.Unique || a.Column.PrimaryKey
	}
	return false
}

type alterForeignKeyCheckKey struct{}

func (db *DB) newAlterForeignKeyCheck(table string) *alterForeignKeyCheck {
	check := &alterForeignKeyCheck{table: table, implicit: map[string]bool{}}
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if idx.Implicit {
			check.implicit[strings.ToLower(idx.Name)] = true
		}
	}
	return check
}

// deferredForeignKeyDrop reports whether a DROP INDEX of an index a foreign
// key needs runs inside a multi-action ALTER TABLE, noting it for finish.
func deferredForeignKeyDrop(ctx context.Context, shown string) bool {
	check, _ := ctx.Value(alterForeignKeyCheckKey{}).(*alterForeignKeyCheck)
	if check == nil || !check.mayServe {
		return false
	}
	check.dropped = append(check.dropped, shown)
	return true
}

// finish refuses the statement when a dropped key left a foreign key
// without an index of the statement's own.
func (check *alterForeignKeyCheck) finish(db *DB) error {
	if len(check.dropped) == 0 {
		return nil
	}
	if db.catalog.MissingReferencedKey(check.table) || len(db.catalog.ForeignKeysWithoutIndex(check.table)) > 0 {
		return foreignKeyIndexDropError(check.dropped[0])
	}
	dropped := map[string]bool{}
	for _, name := range check.dropped {
		dropped[strings.ToLower(name)] = true
	}
	for _, idx := range db.catalog.GetTableIndexes(check.table) {
		if !idx.Implicit {
			continue
		}
		// Made during the statement: a new name, or the name of the
		// implicit index it dropped (made again by ADD COLUMN).
		if (!check.implicit[strings.ToLower(idx.Name)] || dropped[strings.ToLower(idx.DisplayName())]) && !check.forAddedKey(idx.Columns) {
			return foreignKeyIndexDropError(check.dropped[0])
		}
	}
	return nil
}

// unnamedKeyBase is the name MySQL gives an unnamed key over cols before
// making it unique: its first column's name as declared, or
// functional_index for an expression.
func (db *DB) unnamedKeyBase(table string, cols []string) string {
	if len(cols) > 0 && !query.IsFunctionalKeyPart(cols[0]) {
		return db.declaredColumnName(table, cols[0])
	}
	return "functional_index"
}

// forAddedKey reports whether an index over cols is the generated index
// of a foreign key the statement adds.
func (check *alterForeignKeyCheck) forAddedKey(cols []string) bool {
	for _, fk := range check.added {
		if len(fk) != len(cols) {
			continue
		}
		same := true
		for i := range fk {
			same = same && strings.EqualFold(fk[i], cols[i])
		}
		if same {
			return true
		}
	}
	return false
}
