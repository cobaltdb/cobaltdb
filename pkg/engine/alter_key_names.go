package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// alterKeyNamePlan names the unnamed keys an ALTER TABLE with several
// actions adds, as MySQL does: its new key list is the table's keys after
// the statement's DROP INDEX and RENAME INDEX actions, wherever they are
// written, followed by the added keys in order, and an unnamed key takes
// its first column's name made unique among the keys before it. So
// `ADD INDEX (a, c), DROP INDEX a` names the new key a, where running the
// actions in order named it a_2 (Phinx writes such statements: Passbolt's
// folders_relations keys). A named key colliding with a key before it is
// MySQL's 1061, even with an unnamed key of the same statement.
type alterKeyNamePlan struct {
	// final is the name each unnamed ADD INDEX action ends with.
	final map[*query.AlterTableStmt]string
	// reserved holds every name the statement gives a key (lower case).
	reserved map[string]bool
	// renames maps a temporary in-table name to the final one.
	renames map[string]string
	// fkDrops lists dropped keys a foreign key needed: MySQL checks the
	// foreign keys once the statement's keys are in place, so
	// `DROP INDEX k, ADD INDEX (fk_col)` is allowed (finish checks).
	fkDrops []string
}

type alterKeyPlanKey struct{}

// deferredForeignKeyDrop reports whether a DROP INDEX of an index a foreign
// key needs runs inside a multi-action ALTER TABLE, noting it for finish.
func deferredForeignKeyDrop(ctx context.Context, shown string) bool {
	p, _ := ctx.Value(alterKeyPlanKey{}).(*alterKeyNamePlan)
	if p == nil {
		return false
	}
	p.fkDrops = append(p.fkDrops, shown)
	return true
}

// planAlterKeyNames plans the key names of an ALTER TABLE of table with
// actions. A DROP INDEX names a key the table has before the statement
// (1091 otherwise, even for a key an earlier action of the statement adds).
func (db *DB) planAlterKeyNames(table string, actions []*query.AlterTableStmt) (*alterKeyNamePlan, error) {
	names, implicit := db.tableKeyNames(table)
	for _, a := range actions {
		if a.Action != "DROP_INDEX" {
			continue
		}
		if _, ok := names[strings.ToLower(a.ConstraintName)]; !ok {
			return nil, fmt.Errorf("Can't DROP '%s'; check that column/key exists", a.ConstraintName) //nolint:staticcheck // MySQL's message (1091)
		}
	}
	keys := make(map[string]bool, len(names))
	for name := range names {
		keys[name] = true
	}
	plan := &alterKeyNamePlan{
		final:    map[*query.AlterTableStmt]string{},
		reserved: map[string]bool{},
		renames:  map[string]string{},
	}
	for _, a := range actions {
		switch a.Action {
		case "DROP_INDEX":
			delete(keys, strings.ToLower(a.ConstraintName))
		case "RENAME_INDEX":
			delete(keys, strings.ToLower(a.OldName))
			keys[strings.ToLower(a.NewName)] = true
			plan.reserved[strings.ToLower(a.NewName)] = true
		}
	}
	for _, a := range actions {
		if a.Action != "ADD_INDEX" && a.Action != "ADD_FULLTEXT" {
			continue
		}
		if a.ConstraintName != "" {
			lower := strings.ToLower(a.ConstraintName)
			if keys[lower] && !implicit[lower] {
				return nil, fmt.Errorf("Duplicate key name '%s'", a.ConstraintName) //nolint:staticcheck // MySQL's message (1061)
			}
			keys[lower] = true
			plan.reserved[lower] = true
			continue
		}
		if a.Action != "ADD_INDEX" {
			continue
		}
		base := db.unnamedKeyBase(table, a.ConstraintColumns)
		name := base
		for n := 2; keys[strings.ToLower(name)]; n++ {
			name = base + "_" + strconv.Itoa(n)
		}
		keys[strings.ToLower(name)] = true
		plan.reserved[strings.ToLower(name)] = true
		plan.final[a] = name
	}
	return plan, nil
}

// nameAction returns the action to run for a: an unnamed ADD INDEX gets
// its final name when the table no longer has a key of that name, else
// (its holder is dropped or renamed by a later action) a temporary name
// no key of the statement uses, renamed by finish.
func (p *alterKeyNamePlan) nameAction(db *DB, table string, a *query.AlterTableStmt) *query.AlterTableStmt {
	final, ok := p.final[a]
	if !ok {
		return a
	}
	current, _ := db.tableKeyNames(table)
	name := final
	if _, taken := current[strings.ToLower(final)]; taken {
		base := db.unnamedKeyBase(table, a.ConstraintColumns)
		for n := 2; ; n++ {
			name = base + "_" + strconv.Itoa(n)
			lower := strings.ToLower(name)
			if _, used := current[lower]; !used && !p.reserved[lower] {
				break
			}
		}
		p.renames[strings.ToLower(name)] = final
	}
	named := *a
	named.ConstraintName = name
	return &named
}

// finish gives the keys that took a temporary name their final one and
// refuses the statement when a foreign key lost its last index.
func (p *alterKeyNamePlan) finish(db *DB, table string) error {
	if len(p.fkDrops) > 0 && len(db.catalog.ForeignKeysWithoutIndex(table)) > 0 {
		return foreignKeyIndexDropError(p.fkDrops[0])
	}
	for temp, final := range p.renames {
		current, _ := db.tableKeyNames(table)
		if _, taken := current[strings.ToLower(final)]; taken {
			continue // another action took it meanwhile: keep the name
		}
		catalogName := db.indexNameOnTable(table, temp)
		if err := db.catalog.RenameIndexAs(table, catalogName, catalogName, final); err != nil {
			return err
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
