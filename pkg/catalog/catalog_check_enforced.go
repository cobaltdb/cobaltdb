package catalog

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// detachColumnCheck turns the column-level CHECK that tableChecks names
// name into a table-level one (the column keeps only the check its type
// implies), so DROP CHECK and ALTER CHECK ... [NOT] ENFORCED reach column
// checks too: both failed with 3821. Every check's generated name is
// frozen first, so no other check is renamed. It returns the check's
// position in t.Checks.
func detachColumnCheck(t *TableDef, name string) (int, bool, error) {
	names := tableChecks(t)
	k := 0
	target := -1
	for i, col := range t.Columns {
		if declaredCheck(col) == "" {
			continue
		}
		if k < len(names) && strings.EqualFold(names[k].name, name) {
			target = i
			break
		}
		k++
	}
	if target < 0 {
		return 0, false, nil
	}
	freezeCheckNames(t)
	col := &t.Columns[target]
	declared := declaredCheck(*col)
	expr, err := parseStoredExpression(declared, t.Columns)
	if err != nil {
		return 0, false, err
	}
	implied := implicitTypeCheck(*col)
	var impliedExpr query.Expression
	if implied != "" {
		if impliedExpr, err = parseStoredExpression(implied, t.Columns); err != nil {
			return 0, false, err
		}
	}
	t.Checks = append(t.Checks, CheckDef{Name: col.CheckName, CheckStr: declared, Check: expr})
	col.CheckName, col.CheckStr, col.Check = "", implied, impliedExpr
	return len(t.Checks) - 1, true, nil
}

// findTableCheck returns the position in t.Checks of the CHECK named
// name (generated names included), detaching a column-level one.
func findTableCheck(t *TableDef, name string) (int, bool, error) {
	if i, ok := unnamedTableCheck(t, name); ok {
		freezeCheckNames(t)
		return i, true, nil
	}
	for i, chk := range t.Checks {
		if strings.EqualFold(chk.Name, name) {
			return i, true, nil
		}
	}
	return detachColumnCheck(t, name)
}

// errCheckNotFound is MySQL's 3821.
func errCheckNotFound(name string) error {
	return fmt.Errorf("Check constraint '%s' is not found in the table.", name) //nolint:staticcheck // MySQL's message
}

// columnCheckState is a column's check fields, kept for undo.
type columnCheckState struct {
	name, text string
	expr       query.Expression
}

func columnChecksOf(t *TableDef) []columnCheckState {
	out := make([]columnCheckState, len(t.Columns))
	for i, col := range t.Columns {
		out[i] = columnCheckState{col.CheckName, col.CheckStr, col.Check}
	}
	return out
}

func restoreColumnChecks(t *TableDef, saved []columnCheckState) {
	if len(saved) != len(t.Columns) {
		return
	}
	for i, s := range saved {
		t.Columns[i].CheckName, t.Columns[i].CheckStr, t.Columns[i].Check = s.name, s.text, s.expr
	}
}

// AlterCheckEnforcement runs ALTER TABLE t ALTER CHECK name [NOT]
// ENFORCED: a NOT ENFORCED check is kept (SHOW CREATE TABLE,
// information_schema ENFORCED = NO) but not checked, as in MySQL;
// enforcing it again checks every row first (3819).
func (c *Catalog) AlterCheckEnforcement(tableName, name string, enforced bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	table, err := c.getTableLocked(tableName)
	if err != nil {
		return err
	}
	oldChecks, oldColumns := cloneCheckDefs(table.Checks), columnChecksOf(table)
	restore := func() {
		table.Checks = oldChecks
		restoreColumnChecks(table, oldColumns)
	}
	i, ok, err := findTableCheck(table, name)
	if err != nil || !ok {
		restore()
		if err == nil {
			err = errCheckNotFound(name)
		}
		return err
	}
	if enforced && table.Checks[i].Check == nil {
		restore()
		return fmt.Errorf("check constraint '%s' cannot be enforced: its stored expression could not be read", name)
	}
	table.Checks[i].NotEnforced = !enforced
	if enforced {
		if err := c.validateCheckConstraintsLocked(table, true); err != nil {
			restore()
			return err
		}
	}
	if err := c.storeTableDef(table); err != nil {
		restore()
		return err
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:          undoAlterChecks,
			tableName:       tableName,
			oldChecks:       oldChecks,
			oldColumnChecks: oldColumns,
		})
	}
	return nil
}

// renameGeneratedCheckNames renames the CHECKs of a table renamed from
// old to new whose names start with old's generated prefix (old_chk_), as
// MySQL does: their names are fixed when they are created.
func renameGeneratedCheckNames(t *TableDef, old, new string) {
	prefix := strings.ToLower(old) + "_chk_"
	rename := func(name string) string {
		if strings.HasPrefix(strings.ToLower(name), prefix) {
			return new + "_chk_" + name[len(prefix):]
		}
		return name
	}
	for i := range t.Columns {
		t.Columns[i].CheckName = rename(t.Columns[i].CheckName)
	}
	for i := range t.Checks {
		t.Checks[i].Name = rename(t.Checks[i].Name)
	}
}

// nameChecksInDefinitionOrder gives the unnamed CHECKs of a table CREATE
// TABLE made their generated names (t_chk_1, ...) in the order they were
// written, column and table checks alike, and fixes them, as MySQL does;
// numbering column checks first named them differently.
func nameChecksInDefinitionOrder(t *TableDef, stmt *query.CreateTableStmt) {
	type pending struct {
		seq  int
		name *string
	}
	var unnamed []pending
	taken := map[string]bool{}
	for _, sc := range stmt.Columns {
		if sc == nil || sc.CheckSeq == 0 {
			continue
		}
		for i := range t.Columns {
			if !strings.EqualFold(t.Columns[i].Name, sc.Name) || declaredCheck(t.Columns[i]) == "" {
				continue
			}
			if t.Columns[i].CheckName == "" {
				unnamed = append(unnamed, pending{sc.CheckSeq, &t.Columns[i].CheckName})
			}
		}
	}
	for i := range t.Checks {
		if i < len(stmt.CheckConstraints) && t.Checks[i].Name == "" {
			unnamed = append(unnamed, pending{stmt.CheckConstraints[i].Seq, &t.Checks[i].Name})
		}
	}
	if len(unnamed) == 0 {
		return
	}
	for _, col := range t.Columns {
		if col.CheckName != "" {
			taken[strings.ToLower(col.CheckName)] = true
		}
	}
	for _, chk := range t.Checks {
		if chk.Name != "" {
			taken[strings.ToLower(chk.Name)] = true
		}
	}
	sort.SliceStable(unnamed, func(i, j int) bool { return unnamed[i].seq < unnamed[j].seq })
	n := 0
	for _, u := range unnamed {
		for {
			n++
			name := fmt.Sprintf("%s_chk_%d", checkTableName(t), n)
			if !taken[strings.ToLower(name)] {
				*u.name = name
				taken[strings.ToLower(name)] = true
				break
			}
		}
	}
}

// HasTableCheck reports a CHECK constraint of table known by name, as
// SHOW CREATE TABLE names it (tableChecks), without changing the table.
func (c *Catalog) HasTableCheck(tableName, name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return false
	}
	for _, chk := range tableChecks(table) {
		if strings.EqualFold(chk.name, name) {
			return true
		}
	}
	return false
}

// HighestCheckNumber is the highest N of table's checks named
// <table>_chk_N, skipping the checks named in except (an ALTER TABLE
// dropping them): the ALTER's unnamed ADD CHECKs take N+1, N+2, ... in
// statement order, the names MySQL's errors give them.
func (c *Catalog) HighestCheckNumber(tableName string, except map[string]bool) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return 0
	}
	prefix := strings.ToLower(checkTableName(table)) + "_chk_"
	highest := 0
	for _, chk := range tableChecks(table) {
		lower := strings.ToLower(chk.name)
		if except[lower] {
			continue
		}
		if rest, ok := strings.CutPrefix(lower, prefix); ok {
			if n, err := strconv.Atoi(rest); err == nil && n > highest {
				highest = n
			}
		}
	}
	return highest
}

// checkTableName is the table name generated CHECK names start with: a
// temporary table's given name, not its session-prefixed catalog name
// (__tmp<session>__t), as MySQL names them.
func checkTableName(t *TableDef) string {
	if t.Temporary {
		return GivenTableName(t.Name)
	}
	return t.Name
}

// GivenTableName is a session's temporary table name without the
// __tmp<session>__ prefix of its catalog name; other names unchanged.
func GivenTableName(name string) string {
	rest, ok := strings.CutPrefix(name, "__tmp")
	if !ok {
		return name
	}
	i := strings.Index(rest, "__")
	if i <= 0 || strings.Trim(rest[:i], "0123456789") != "" {
		return name
	}
	return rest[i+2:]
}
