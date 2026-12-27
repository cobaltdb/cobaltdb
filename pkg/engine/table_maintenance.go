package engine

import (
	"context"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's table maintenance statements. Tools such as mysqlcheck, MySQL
// Workbench and online schema change tools run them and read the result set
// (Table, Op, Msg_type, Msg_text; CHECKSUM: Table, Checksum); they failed
// to parse. ANALYZE refreshes the table statistics, OPTIMIZE removes expired
// row versions (VACUUM) and analyzes, CHECK verifies that rows decode and
// that every secondary index matches the rows (Catalog.CheckTable), REPAIR
// rebuilds the secondary indexes (REINDEX), and CHECKSUM returns a checksum
// of the rows. A missing table is reported in its rows, as MySQL does, not
// as a statement error.
func (db *DB) executeTableMaintenance(ctx context.Context, stmt *query.TableMaintenanceStmt) (*Rows, error) {
	schema := schemaName(ctx)
	op := strings.ToLower(stmt.Op)
	if stmt.Op == "CHECKSUM" {
		rows := &Rows{columns: []string{"Table", "Checksum"}}
		for _, t := range stmt.Tables {
			sum, err := db.catalog.TableChecksum(t)
			if err != nil {
				rows.rows = append(rows.rows, []interface{}{schema + "." + t, nil})
				continue
			}
			rows.rows = append(rows.rows, []interface{}{schema + "." + t, sum})
		}
		return rows, nil
	}
	rows := &Rows{columns: []string{"Table", "Op", "Msg_type", "Msg_text"}}
	add := func(t, msgType, text string) {
		rows.rows = append(rows.rows, []interface{}{schema + "." + t, op, msgType, text})
	}
	for _, t := range stmt.Tables {
		if _, verr := db.catalog.GetView(t); verr == nil && stmt.Op == "CHECK" {
			// CHECK TABLE of a view checks its definition, as MySQL does.
			if db.viewIsValid(t) {
				add(t, "status", "OK")
			} else {
				add(t, "Error", invalidViewMessage(schema+"."+t))
				add(t, "error", "Corrupt")
			}
			continue
		}
		if stmt.Op == "ASSIGN_TO_KEYCACHE" || stmt.Op == "PRELOAD_KEYS" {
			// MyISAM's key cache: InnoDB tables answer with a note.
			_, verr := db.catalog.GetView(t)
			switch _, err := db.catalog.GetTable(t); {
			case err == nil:
				add(t, "note", "The storage engine for the table doesn't support "+op)
			case verr == nil:
				add(t, "Error", "'"+schema+"."+t+"' is not BASE TABLE")
				add(t, "status", "Operation failed")
			default:
				add(t, "Error", "Table '"+schema+"."+t+"' doesn't exist")
				add(t, "status", "Operation failed")
			}
			continue
		}
		if _, err := db.catalog.GetTable(t); err != nil {
			add(t, "Error", "Table '"+schema+"."+t+"' doesn't exist")
			add(t, "status", "Operation failed")
			continue
		}
		var problems []string
		var err error
		switch stmt.Op {
		case "ANALYZE":
			err = db.catalog.Analyze(t)
		case "OPTIMIZE":
			if err = db.catalog.VacuumTable(t, db.options.Maintenance.AutoVacuumRetention); err == nil {
				err = db.catalog.Analyze(t)
			}
			if err == nil {
				db.catalog.ResetNullPartKeys(t, nil, false, nil) // MySQL recreates the table
			}
		case "CHECK":
			problems, err = db.catalog.CheckTable(t)
		case "REPAIR":
			// Through execute, like REINDEX, so the rebuilt index trees are
			// persisted and a hot backup is respected; the key format is
			// kept (only an explicit REINDEX moves to prefix keys).
			_, err = db.execute(ctx, "REINDEX "+t, &query.ReindexStmt{Name: t, KeepKeyFormat: true}, nil)
		}
		if err != nil {
			add(t, "Error", err.Error())
			add(t, "status", "Operation failed")
			continue
		}
		for _, p := range problems {
			add(t, "Error", p)
		}
		if len(problems) > 0 {
			add(t, "error", "Corrupt")
			continue
		}
		if stmt.Op == "OPTIMIZE" {
			// InnoDB's note, which tools (phpMyAdmin, mysqlcheck) show.
			add(t, "note", "Table does not support optimize, doing recreate + analyze instead")
		}
		add(t, "status", "OK")
	}
	return rows, nil
}
