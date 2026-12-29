package engine

import (
	"errors"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// onlineLimit is what InnoDB's online DDL allows an ALTER TABLE action:
// the error each of ALGORITHM=INSTANT, ALGORITHM=INPLACE and LOCK=NONE
// gives for it ("" when allowed).
type onlineLimit struct {
	instant, inplace, lockNone string
}

const (
	instantRefused = "ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=COPY/INPLACE."
	inplaceRefused = "ALGORITHM=INPLACE is not supported for this operation. Try ALGORITHM=COPY."
	lockRefused    = "LOCK=NONE is not supported for this operation. Try LOCK=SHARED."
	copyLockReason = "COPY algorithm requires a lock."
)

// reasonLimit is a limit with MySQL's 1846 texts for reason (copy: the
// action needs ALGORITHM=COPY, else INPLACE takes it).
func reasonLimit(reason string, copy bool) onlineLimit {
	l := onlineLimit{
		instant:  "ALGORITHM=INSTANT is not supported. Reason: " + reason + " Try ALGORITHM=COPY/INPLACE.",
		lockNone: "LOCK=NONE is not supported. Reason: " + reason + " Try LOCK=SHARED.",
	}
	if copy {
		l.inplace = "ALGORITHM=INPLACE is not supported. Reason: " + reason + " Try ALGORITHM=COPY."
	}
	return l
}

// onlineActionLimit classifies one action as InnoDB does for a table with
// rows: instant changes (columns added, dropped, renamed, defaults,
// visibility, ENUM/SET members appended, CHECKs dropped or not enforced),
// in-place rebuilds (indexes, nullability, column order, table options)
// and copies (type changes, STORED columns, enforced CHECKs).
func (db *DB) onlineActionLimit(table string, a *query.AlterTableStmt, actions []*query.AlterTableStmt) onlineLimit {
	inplaceOnly := onlineLimit{instant: instantRefused}
	switch a.Action {
	case "ADD":
		if a.Column.Generated != nil && a.Column.GeneratedStored {
			return onlineLimit{instantRefused, inplaceRefused, lockRefused}
		}
	case "MODIFY", "CHANGE":
		name := a.Column.Name
		if a.Action == "CHANGE" {
			name = a.OldName
		}
		if a.Column.Generated != nil && a.Column.GeneratedStored || db.generatedKind(table, name) != "" {
			return onlineLimit{instantRefused, inplaceRefused, lockRefused}
		}
		switch db.catalog.ColumnAlterKind(table, name, a.Column.SQLType, a.Column.NotNull || a.Column.PrimaryKey) {
		case "copy":
			l := reasonLimit("Cannot change column type INPLACE.", true)
			l.instant = "ALGORITHM=INSTANT is not supported. Reason: Need to rebuild the table to change column type. Try ALGORITHM=COPY/INPLACE."
			return l
		case "inplace":
			return inplaceOnly
		}
		if a.First || a.After != "" {
			return inplaceOnly
		}
	case "CONVERT_CHARSET":
		l := reasonLimit("Cannot change column type INPLACE.", true)
		l.instant = "ALGORITHM=INSTANT is not supported. Reason: Need to rebuild the table to change column type. Try ALGORITHM=COPY/INPLACE."
		return l
	case "ADD_FULLTEXT":
		return reasonLimit("Fulltext index creation requires a lock.", false)
	case "ADD_INDEX":
		if a.Spatial {
			return reasonLimit("Do not support online operation on table with GIS index.", false)
		}
		return inplaceOnly
	case "DROP_PRIMARY_KEY":
		for _, o := range actions {
			if o.Action == "ADD_PRIMARY_KEY" {
				return inplaceOnly
			}
		}
		return reasonLimit("Dropping a primary key is not allowed without also adding a new primary key.", true)
	case "ADD_CONSTRAINT":
		switch {
		case a.ForeignKey != nil && !db.catalog.ForeignKeyChecksOff():
			return reasonLimit("Adding foreign keys needs foreign_key_checks=OFF.", true)
		case a.ForeignKey != nil:
			return inplaceOnly
		case a.ConstraintType == "CHECK" && !a.ConstraintNotEnforced:
			return onlineLimit{
				instant:  "ALGORITHM=INSTANT is not supported for this operation. Try ALGORITHM=COPY.",
				inplace:  inplaceRefused,
				lockNone: "LOCK=NONE is not supported. Reason: " + copyLockReason + " Try LOCK=SHARED.",
			}
		}
	case "DROP_CONSTRAINT":
		if a.ConstraintType == "FOREIGN KEY" {
			return inplaceOnly
		}
	case "ADD_PRIMARY_KEY", "DROP_INDEX", "RENAME_INDEX", "INDEX_VISIBILITY", "TABLE_OPTIONS", "AUTO_INCREMENT":
		return inplaceOnly
	case "KEYS_HINT":
		if a.Force || a.Engine != "" {
			return inplaceOnly
		}
	}
	return onlineLimit{}
}

// checkOnlineDDL gives MySQL's 1845/1846 for an ALTER TABLE whose
// ALGORITHM or LOCK clause its actions cannot take.
func (db *DB) checkOnlineDDL(table string, actions []*query.AlterTableStmt) error {
	algorithm, lock := "", ""
	renameOnly := true
	for _, a := range actions {
		if a.Action == "KEYS_HINT" {
			if a.Algorithm != "" {
				algorithm = a.Algorithm
			}
			if a.Lock != "" {
				lock = a.Lock
			}
			if !a.Force && a.Engine == "" {
				continue
			}
		}
		if a.Action != "RENAME_TABLE" {
			renameOnly = false
		}
	}
	if (algorithm == "" || algorithm == "DEFAULT") && (lock == "" || lock == "DEFAULT" || lock == "EXCLUSIVE") {
		return nil
	}
	if t, err := db.catalog.GetTable(table); err == nil && len(t.PrimaryKey) > 0 {
		dropsKey := false
		for _, a := range actions {
			dropsKey = dropsKey || a.Action == "DROP_PRIMARY_KEY"
		}
		for _, a := range actions {
			if a.Action == "ADD_PRIMARY_KEY" && !dropsKey {
				return nil // 1068 comes first
			}
		}
	}
	if algorithm == "COPY" {
		if lock == "NONE" {
			return errors.New("LOCK=NONE is not supported. Reason: " + copyLockReason + " Try LOCK=SHARED.") //nolint:staticcheck // MySQL's message (1846)
		}
		return nil
	}
	if renameOnly && (lock == "NONE" || lock == "SHARED") {
		return errors.New("LOCK=NONE/SHARED is not supported for this operation. Try LOCK=EXCLUSIVE.") //nolint:staticcheck // MySQL's message (1845)
	}
	for _, a := range actions {
		l := db.onlineActionLimit(table, a, actions)
		switch {
		case algorithm == "INSTANT" && l.instant != "":
			return errors.New(l.instant)
		case algorithm == "INPLACE" && l.inplace != "":
			return errors.New(l.inplace)
		}
	}
	if lock == "NONE" {
		for _, a := range actions {
			if l := db.onlineActionLimit(table, a, actions); l.lockNone != "" {
				return errors.New(l.lockNone)
			}
		}
	}
	return nil
}
