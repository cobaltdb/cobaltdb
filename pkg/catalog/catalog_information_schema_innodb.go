package catalog

import (
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// InnoDB's information_schema tables (catalog_innodb_tables_data.go):
// INNODB_FOREIGN/_COLS list the foreign keys, INNODB_TABLESTATS the
// tables, INNODB_METRICS MySQL's counters (those the engine keeps through
// the status provider, the rest 0), INNODB_BUFFER_POOL_STATS one pool,
// RESOURCE_GROUPS MySQL's two default groups, INNODB_CMP* a row of zeros
// per compressed page size; the others have no rows.

func init() {
	for name := range innodbEmptyTables {
		informationSchemaMoreTables = append(informationSchemaMoreTables, name)
	}
	for name := range innodbTableColumns {
		informationSchemaMoreTables = append(informationSchemaMoreTables, name)
	}
	sort.Strings(informationSchemaMoreTables)
}

// Foreign key action bits of INNODB_FOREIGN.TYPE (InnoDB's DICT_FOREIGN_*).
func innodbForeignType(fk ForeignKeyDef) int64 {
	var t int64
	switch referentialRule(fk.OnDelete) {
	case "CASCADE":
		t |= 1
	case "SET NULL":
		t |= 2
	case "NO ACTION":
		t |= 16
	}
	switch referentialRule(fk.OnUpdate) {
	case "CASCADE":
		t |= 4
	case "SET NULL":
		t |= 8
	case "NO ACTION":
		t |= 32
	}
	return t
}

// innodbMetricStatus are INNODB_METRICS counters the engine keeps, by the
// status variable holding them.
var innodbMetricStatus = map[string]string{
	"lock_deadlocks": "Innodb_deadlocks", "lock_row_lock_current_waits": "Innodb_row_lock_current_waits",
	"lock_row_lock_time": "Innodb_row_lock_time", "lock_row_lock_time_max": "Innodb_row_lock_time_max",
	"lock_row_lock_waits": "Innodb_row_lock_waits", "lock_row_lock_time_avg": "Innodb_row_lock_time_avg",
	"dml_inserts": "Innodb_rows_inserted", "dml_deletes": "Innodb_rows_deleted",
	"dml_updates": "Innodb_rows_updated", "dml_reads": "Innodb_rows_read",
}

// innodbMetricValues are MySQL's constant INNODB_METRICS values.
var innodbMetricValues = map[string]int64{
	"buffer_pool_size": 134217728, "buffer_pool_pages_total": 8192, "innodb_page_size": 16384,
}

// innodbTableResult builds an InnoDB information_schema table; ok is
// false for another name. sorted are the session's tables.
func (c *Catalog) innodbTableResult(table, schema string, sorted []*TableDef) (*cteResultSet, bool) {
	if table == "st_spatial_reference_systems" {
		rs := &cteResultSet{columns: stSpatialReferenceSystemsColumns}
		for _, r := range stSpatialReferenceSystemRows() {
			rs.rows = append(rs.rows, append([]interface{}(nil), r...))
		}
		return rs, true
	}
	if cols, ok := query.PerformanceSchemaTables[table]; ok {
		return &cteResultSet{columns: cols}, true
	}
	if cols, ok := innodbEmptyTables[table]; ok {
		rs := &cteResultSet{columns: cols}
		if strings.HasPrefix(table, "innodb_cmp") && !strings.HasPrefix(table, "innodb_cmp_per_index") {
			// One row of zeros per compressed page size, as MySQL lists
			// them with no compressed tables.
			for size := int64(1024); size <= 16384; size *= 2 {
				row := make([]interface{}, len(cols))
				for i := range row {
					row[i] = int64(0)
				}
				row[0] = size
				rs.rows = append(rs.rows, row)
			}
		}
		return rs, true
	}
	cols, ok := innodbTableColumns[table]
	if !ok {
		return nil, false
	}
	rs := &cteResultSet{columns: cols}
	add := func(row ...interface{}) { rs.rows = append(rs.rows, row) }
	switch table {
	case "innodb_foreign", "innodb_foreign_cols":
		type fkRow struct {
			id string
			t  *TableDef
			fk ForeignKeyDef
		}
		var fks []fkRow
		for _, t := range sorted {
			if t.Temporary {
				continue
			}
			for n, fk := range t.ForeignKeys {
				fks = append(fks, fkRow{schema + "/" + foreignKeyName(t, fk, n), t, fk})
			}
		}
		sort.SliceStable(fks, func(i, j int) bool { return fks[i].id < fks[j].id })
		for _, f := range fks {
			if table == "innodb_foreign" {
				add(f.id, schema+"/"+f.t.Name, schema+"/"+f.fk.ReferencedTable, int64(len(f.fk.Columns)), innodbForeignType(f.fk))
				continue
			}
			refs := f.fk.ReferencedColumns
			if parent, err := c.getTableLocked(f.fk.ReferencedTable); err == nil {
				refs = referencedColumnsForTable(parent, f.fk)
			}
			for i, col := range f.fk.Columns {
				var ref interface{}
				if i < len(refs) {
					ref = refs[i]
				}
				add(f.id, col, ref, int64(i+1))
			}
		}
	case "innodb_tablestats":
		for i, t := range sorted {
			if t.Temporary {
				continue
			}
			others := int64(0)
			for _, idx := range c.indexes {
				if idx != nil && !idx.Hidden && strings.EqualFold(idx.TableName, t.Name) {
					others++
				}
			}
			autoInc := int64(0)
			for _, col := range t.Columns {
				if col.AutoIncrement {
					autoInc = atomic.LoadInt64(&t.AutoIncSeq) + 1
					break
				}
			}
			add(int64(i+1), schema+"/"+t.Name, "Initialized", c.estimatedTableRows(t), int64(1), others, int64(0), autoInc, int64(1))
		}
	case "innodb_metrics":
		status := map[string]int64{}
		if fn, _ := c.statusProvider.Load().(func(bool) [][2]string); fn != nil {
			for _, kv := range fn(true) {
				if v, err := strconv.ParseInt(kv[1], 10, 64); err == nil {
					status[kv[0]] = v
				}
			}
		}
		uptime := status["Uptime"]
		enabledAt := time.Now().Add(-time.Duration(uptime) * time.Second).In(systemLocation()).Format("2006-01-02 15:04:05")
		for _, m := range innodbMetrics {
			if !m.enabled {
				add(m.name, m.subsystem, int64(0), nil, nil, nil, int64(0), nil, nil, nil, nil, nil, nil, nil, "disabled", m.typ, m.comment)
				continue
			}
			v, constant := innodbMetricValues[m.name]
			if name, ok := innodbMetricStatus[m.name]; ok {
				v = status[name]
			}
			var maxCount, minCount, avg interface{}
			if v != 0 {
				maxCount = v
			}
			if constant {
				minCount = v
			} else if uptime > 0 {
				avg = float64(v) / float64(uptime)
			} else {
				avg = int64(0)
			}
			add(m.name, m.subsystem, v, maxCount, minCount, avg, v, maxCount, minCount, nil, enabledAt, nil, uptime, nil, "enabled", m.typ, m.comment)
		}
	case "innodb_buffer_pool_stats":
		row := make([]interface{}, len(cols))
		for i := range row {
			row[i] = int64(0)
		}
		row[1], row[2] = int64(8192), int64(8192) // POOL_SIZE, FREE_BUFFERS
		for _, i := range []int{12, 13, 17, 18, 19, 26, 27} {
			row[i] = float64(0) // the rates
		}
		add(row...)
	case "resource_groups":
		cpus := "0-" + strconv.Itoa(runtime.NumCPU()-1)
		if runtime.NumCPU() == 1 {
			cpus = "0"
		}
		add("USR_default", "USER", int64(1), cpus, int64(0))
		add("SYS_default", "SYSTEM", int64(1), cpus, int64(0))
	case "innodb_columns":
		// InnoDB's internal type codes are not kept: no rows.
	}
	return rs, true
}
