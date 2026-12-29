package query

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// maxIdentifierLength is MySQL's NAME_CHAR_LEN.
const maxIdentifierLength = 64

// identifierTooLong is MySQL's 1059 for a name past 64 characters.
func identifierTooLong(name string) error {
	if utf8.RuneCountInString(name) > maxIdentifierLength {
		return fmt.Errorf("Identifier name '%s' is too long", name) //nolint:staticcheck // MySQL's message (1059)
	}
	return nil
}

// identifierNameError gives the errors MySQL's parser raises for names a
// statement defines: 1059 for a column, CHECK or foreign key, view,
// database, stored program or CTE name past 64 characters, 3061 for such
// a user variable name in SET, and 1280 for an index name ending with a
// space, 1103 for a dropped table's.
func identifierNameError(stmt Statement) error {
	switch s := stmt.(type) {
	case *CreateTableStmt:
		for _, c := range s.Columns {
			if c != nil {
				if err := identifierTooLong(c.Name); err != nil {
					return err
				}
			}
		}
		for _, cc := range s.CheckConstraints {
			if err := identifierTooLong(cc.Name); err != nil {
				return err
			}
		}
		if err := partitionNamesError(s.Partition); err != nil {
			return err
		}
		for _, fk := range s.ForeignKeys {
			if fk != nil {
				if err := identifierTooLong(fk.Name); err != nil {
					return err
				}
			}
		}
		for _, idx := range s.Indexes {
			if err := indexNameError(idx.Name); err != nil {
				return err
			}
		}
		for _, u := range s.NamedUniqueConstraints {
			if err := indexNameError(u.Name); err != nil {
				return err
			}
		}
	case *AlterTableStmt:
		for _, a := range append([]*AlterTableStmt{s}, s.More...) {
			if err := alterNameError(a); err != nil {
				return err
			}
		}
	case *CreateIndexStmt:
		return indexNameError(s.Index)
	case *CreateViewStmt:
		if strings.HasSuffix(s.Name, " ") {
			return fmt.Errorf("Incorrect table name '%s'", s.Name) //nolint:staticcheck // MySQL's message (1103)
		}
		return identifierTooLong(s.Name)
	case *CreateDatabaseStmt:
		if strings.HasSuffix(s.Name, " ") {
			return fmt.Errorf("Incorrect database name '%s'", s.Name) //nolint:staticcheck // MySQL's message (1102)
		}
		return identifierTooLong(s.Name)
	case *CreateProcedureStmt:
		if strings.HasSuffix(s.Name, " ") {
			return fmt.Errorf("Incorrect routine name '%s'", s.Name) //nolint:staticcheck // MySQL's message (1458)
		}
		return identifierTooLong(s.Name)
	case *CreateTriggerStmt:
		return identifierTooLong(s.Name)
	case *SelectStmtWithCTE:
		for _, cte := range s.CTEs {
			if cte != nil {
				if err := identifierTooLong(cte.Name); err != nil {
					return err
				}
			}
		}
	case *SetVarStmt:
		for _, a := range s.Assignments {
			if a == nil || !strings.HasPrefix(a.Name, "@") || strings.HasPrefix(a.Name, "@@") {
				continue
			}
			if name := strings.TrimPrefix(a.Name, "@"); utf8.RuneCountInString(name) > maxIdentifierLength {
				return fmt.Errorf("User variable name '%s' is illegal", name) //nolint:staticcheck // MySQL's message (3061)
			}
		}
	case *DropTableStmt:
		for _, name := range append([]string{s.Table}, s.More...) {
			if strings.HasSuffix(name, " ") {
				return fmt.Errorf("Incorrect table name '%s'", name) //nolint:staticcheck // MySQL's message (1103)
			}
			if err := identifierTooLong(name); err != nil {
				return err // even with IF EXISTS
			}
		}
	}
	return nil
}

// indexNameError is 1280 for an index name ending with a space, 1059 for
// one past 64 characters.
func indexNameError(name string) error {
	if strings.HasSuffix(name, " ") {
		return fmt.Errorf("Incorrect index name '%s'", name) //nolint:staticcheck // MySQL's message (1280)
	}
	return identifierTooLong(name)
}

// alterNameError checks the names one ALTER TABLE action defines: a
// renamed column's (1166 past 64 characters, as MySQL words it there), a
// key's, constraint's or foreign key's.
// partitionNamesError checks partition names: 1567 for one ending in a
// space, 1059 past 64 characters.
func partitionNamesError(def *PartitionDef) error {
	if def == nil {
		return nil
	}
	for _, p := range def.Partitions {
		if p == nil {
			continue
		}
		if strings.HasSuffix(p.Name, " ") {
			return fmt.Errorf("Incorrect partition name") //nolint:staticcheck // MySQL's message (1567)
		}
		if err := identifierTooLong(p.Name); err != nil {
			return err
		}
	}
	return nil
}

func alterNameError(a *AlterTableStmt) error {
	if err := partitionNamesError(a.NewPartitions); err != nil {
		return err
	}
	switch a.Action {
	case "RENAME_COLUMN":
		if utf8.RuneCountInString(a.NewName) > maxIdentifierLength {
			return fmt.Errorf("Incorrect column name '%s'", a.NewName) //nolint:staticcheck // MySQL's message (1166)
		}
	case "RENAME_INDEX":
		return indexNameError(a.NewName)
	}
	if a.ConstraintName != "" {
		switch strings.ToUpper(a.ConstraintType) {
		case "CHECK", "FOREIGN KEY", "FOREIGN_KEY":
			if err := identifierTooLong(a.ConstraintName); err != nil {
				return err
			}
		default:
			if err := indexNameError(a.ConstraintName); err != nil {
				return err
			}
		}
	}
	if a.ForeignKey != nil {
		return identifierTooLong(a.ForeignKey.Name)
	}
	return nil
}
