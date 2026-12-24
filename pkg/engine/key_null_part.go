package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// keysBeforePrimaryKey names the UNIQUE keys of a CREATE TABLE defined
// before its table-level PRIMARY KEY ("p:" in KeyOrder) over a column
// only that key makes NOT NULL: MySQL prepared them as keys with a
// nullable part, which decides their place in SHOW CREATE TABLE until the
// next ALTER TABLE (Catalog.MarkNullPartKeys).
func keysBeforePrimaryKey(stmt *query.CreateTableStmt, keyNames map[string]string) []string {
	pk := map[string]bool{}
	for _, c := range stmt.PrimaryKey {
		pk[strings.ToLower(c)] = true
	}
	if len(pk) == 0 {
		return nil
	}
	declaredNotNull := map[string]bool{}
	for _, col := range stmt.Columns {
		if col != nil && (col.NotNull || col.PrimaryKey) {
			declaredNotNull[strings.ToLower(col.Name)] = true
		}
	}
	var names []string
	for _, ref := range stmt.KeyOrder {
		kind, arg, _ := strings.Cut(ref, ":")
		var cols []string
		switch kind {
		case "p":
			return names
		case "c":
			cols = []string{arg}
			ref = "c:" + strings.ToLower(arg)
		case "u", "n":
			i := -1
			for j, r := range []byte(arg) {
				if r < '0' || r > '9' {
					i = -1
					break
				}
				if j == 0 {
					i = 0
				}
				i = i*10 + int(r-'0')
			}
			switch {
			case i < 0:
			case kind == "u" && i < len(stmt.UniqueConstraints):
				cols = stmt.UniqueConstraints[i]
			case kind == "n" && i < len(stmt.NamedUniqueConstraints):
				cols = stmt.NamedUniqueConstraints[i].Columns
			}
		}
		name := keyNames[ref]
		if name == "" {
			continue
		}
		for _, c := range cols {
			if l := strings.ToLower(c); pk[l] && !declaredNotNull[l] {
				names = append(names, name)
				break
			}
		}
	}
	return nil // no table-level PRIMARY KEY
}

// alterPrimaryKeyAdded reports whether an ALTER TABLE adds a PRIMARY
// KEY, with the columns its actions declare NOT NULL (lower-cased).
func alterPrimaryKeyAdded(stmt *query.AlterTableStmt) (bool, map[string]bool) {
	added := false
	notNull := map[string]bool{}
	for _, a := range append([]*query.AlterTableStmt{stmt}, stmt.More...) {
		if a == nil {
			continue
		}
		switch a.Action {
		case "ADD_PRIMARY_KEY":
			added = true
		case "ADD", "MODIFY", "CHANGE":
			if a.Column.PrimaryKey {
				added = true
			}
			if a.Column.NotNull && a.Column.Name != "" {
				notNull[strings.ToLower(a.Column.Name)] = true
			}
		}
	}
	return added, notNull
}
