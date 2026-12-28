package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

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
	// shown is a table as the statement named it (a temporary table's
	// catalog name hidden).
	shown := func(t string) string {
		if user, ok := temporaryTableUserName(t); ok {
			return schema + "." + user
		}
		return schema + "." + t
	}
	if stmt.Op == "CHECKSUM" {
		rows := &Rows{columns: []string{"Table", "Checksum"}}
		for _, t := range stmt.Tables {
			sum, err := db.catalog.TableChecksum(t)
			if err == nil && stmt.Quick {
				// QUICK reads a live checksum, which InnoDB does not keep.
				rows.rows = append(rows.rows, []interface{}{shown(t), nil})
				continue
			}
			if err != nil {
				rows.rows = append(rows.rows, []interface{}{shown(t), nil})
				continue
			}
			rows.rows = append(rows.rows, []interface{}{shown(t), sum})
		}
		return rows, nil
	}
	rows := &Rows{columns: []string{"Table", "Op", "Msg_type", "Msg_text"}}
	add := func(t, msgType, text string) {
		rows.rows = append(rows.rows, []interface{}{shown(t), op, msgType, text})
	}
	if stmt.Histogram != "" {
		return db.histogramStatement(ctx, stmt, rows)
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
			if _, verr := db.catalog.GetView(t); verr == nil {
				add(t, "Error", "'"+schema+"."+t+"' is not BASE TABLE")
			} else {
				add(t, "Error", "Table '"+schema+"."+t+"' doesn't exist")
			}
			add(t, "status", "Operation failed")
			continue
		}
		if stmt.OnPartitions {
			// ALTER TABLE t ... PARTITION: the table's partitions are
			// checked first; the operation then covers the whole table.
			unknown, err := db.catalog.PartitionsUnknown(t, stmt.Partitions)
			if err == nil && unknown {
				err = fmt.Errorf("Error in list of partitions to %s", shown(t)) //nolint:staticcheck // MySQL's message
			}
			if err != nil {
				add(t, "Error", err.Error())
				add(t, "status", "Operation failed")
				continue
			}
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
		if stmt.Op == "OPTIMIZE" && stmt.OnPartitions {
			add(t, "note", "Table does not support optimize on partitions. All partitions will be rebuilt and analyzed.")
		} else if stmt.Op == "OPTIMIZE" {
			// InnoDB's note, which tools (phpMyAdmin, mysqlcheck) show.
			add(t, "note", "Table does not support optimize, doing recreate + analyze instead")
		}
		if stmt.Op == "REPAIR" && !stmt.OnPartitions {
			// The indexes were rebuilt; InnoDB answers with this note.
			add(t, "note", "The storage engine for the table doesn't support repair")
			continue
		}
		add(t, "status", "OK")
	}
	return rows, nil
}

// histogramStatement runs ANALYZE TABLE ... UPDATE|DROP HISTOGRAM: one
// result row per column, in name order, as MySQL 8.4 answers.
func (db *DB) histogramStatement(ctx context.Context, stmt *query.TableMaintenanceStmt, rows *Rows) (*Rows, error) {
	schema := schemaName(ctx)
	if stmt.Histogram == "UPDATE" && stmt.Buckets == 0 {
		return nil, errors.New("Number of buckets value is out of range in 'ANALYZE TABLE'") //nolint:staticcheck // MySQL's message (1690)
	}
	if stmt.DuplicateColumn != "" {
		return nil, fmt.Errorf("Duplicate column name '%s'", stmt.DuplicateColumn) //nolint:staticcheck // MySQL's message (1060)
	}
	if len(stmt.Tables) > 1 {
		rows.rows = append(rows.rows, []interface{}{"", "histogram", "Error", "Only one table can be specified while modifying histogram statistics."})
		return rows, nil
	}
	table := stmt.Tables[0]
	add := func(msgType, text string) {
		rows.rows = append(rows.rows, []interface{}{schema + "." + table, "histogram", msgType, text})
	}
	if _, err := db.catalog.GetTable(table); err != nil {
		if _, verr := db.catalog.GetView(table); verr == nil {
			add("Error", "Cannot create histogram statistics for a view.")
		} else {
			add("Error", "Table '"+schema+"."+table+"' doesn't exist")
		}
		return rows, nil
	}
	changed := false
	defer func() {
		// Histograms live in the table definition: persist it like DDL
		// (a statement nested in execute leaves that to the outermost).
		if !changed {
			return
		}
		if p, ok := ctx.Value(schemaChangeKey{}).(*bool); ok {
			*p = true
		} else if err := db.persistSchema(); err != nil {
			rows.rows = append(rows.rows, []interface{}{schema + "." + table, "histogram", "Error", err.Error()})
		}
	}()
	cols := append([]string(nil), stmt.Columns...)
	sort.Slice(cols, func(i, j int) bool { return strings.ToLower(cols[i]) < strings.ToLower(cols[j]) })
	for _, column := range cols {
		name, number, problem := db.catalog.HistogramColumn(table, column)
		if stmt.Histogram == "DROP" {
			if name == "" {
				add("Error", problem)
				continue
			}
			had, err := db.catalog.SetColumnHistogram(table, name, nil)
			if err != nil {
				return nil, err
			}
			if had {
				changed = true
				add("status", "Histogram statistics removed for column '"+name+"'.")
			} else {
				add("Error", "No histogram statistics found for column '"+name+"'.")
			}
			continue
		}
		if problem != "" {
			add("Error", problem)
			continue
		}
		var histogram string
		if stmt.UsingData != nil {
			h, why := usingHistogramData(*stmt.UsingData)
			if why != "" {
				add("Error", fmt.Sprintf("Unable to build histogram statistics for column '%s' in table '%s'.'%s'", name, schema, table))
				add("Error", why)
				continue
			}
			histogram = h
		} else {
			expr := query.QuoteIdentifier(name)
			if number {
				expr += " + 0"
			}
			vrows, err := db.query(handlerContext(ctx), "", mustParseSelect("SELECT "+expr+" FROM "+query.QuoteIdentifier(table)), nil)
			if err != nil {
				return nil, err
			}
			values := make([]interface{}, len(vrows.rows))
			for i, r := range vrows.rows {
				values[i] = r[0]
			}
			_ = vrows.Close()
			if histogram, err = db.catalog.BuildHistogram(table, name, values, stmt.Buckets, stmt.AutoUpdate, time.Now()); err != nil {
				return nil, err
			}
		}
		if _, err := db.catalog.SetColumnHistogram(table, name, &histogram); err != nil {
			return nil, err
		}
		changed = true
		add("status", "Histogram statistics created for column '"+name+"'.")
	}
	return rows, nil
}

// usingHistogramData checks USING DATA's histogram JSON: why is MySQL's
// complaint about it.
func usingHistogramData(data string) (string, string) {
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(data), &doc); err != nil {
		return "", "Invalid JSON text in argument 1 to function JSON_TABLE: Invalid value."
	}
	for _, attr := range []string{"histogram-type", "data-type", "buckets", "null-values", "collation-id", "last-updated", "sampling-rate", "number-of-buckets-specified"} {
		if _, ok := doc[attr]; !ok {
			return "", fmt.Sprintf("Missing attribute at '$.\"%s\"'.", attr)
		}
	}
	dec := json.NewDecoder(strings.NewReader(data))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return "", "Invalid JSON"
	}
	text, ok := query.MySQLJSONText(v)
	if !ok {
		return "", "Invalid JSON"
	}
	return text, ""
}

func mustParseSelect(sql string) *query.SelectStmt {
	stmt, err := query.Parse(sql)
	if err != nil {
		panic(err)
	}
	return stmt.(*query.SelectStmt)
}
