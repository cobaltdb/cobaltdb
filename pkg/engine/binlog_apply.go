package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// ApplyBinlogDir replays all verified MySQL v4 binlog segments listed in
// <dir>/<baseName>.index into db, skipping any GTID already present in
// executed. It returns the updated executed GTID set.
func (db *DB) ApplyBinlogDir(ctx context.Context, dir, baseName string, executed *binlog.GTIDSet) (*binlog.GTIDSet, error) {
	applier := binlog.NewApplier(executed, &engineBinlogHandler{db: db})
	if err := applier.ApplyIndex(ctx, dir, baseName); err != nil {
		return applier.ExecutedGTIDs(), err
	}
	return applier.ExecutedGTIDs(), nil
}

// ApplyBinlogSegment replays a single verified MySQL v4 binlog segment into
// db starting at startPos, skipping any GTID already present in executed.
func (db *DB) ApplyBinlogSegment(ctx context.Context, path string, startPos uint32, executed *binlog.GTIDSet) (*binlog.GTIDSet, error) {
	applier := binlog.NewApplier(executed, &engineBinlogHandler{db: db})
	if err := applier.ApplySegment(ctx, path, startPos); err != nil {
		return applier.ExecutedGTIDs(), err
	}
	return applier.ExecutedGTIDs(), nil
}

// SyncFromMySQLSource connects over TCP to a MySQL/CobaltDB primary using
// COM_REGISTER_REPLICA + COM_BINLOG_DUMP_GTID, replays all unexecuted GTID
// transactions into db, and returns the updated executed GTID set.
func (db *DB) SyncFromMySQLSource(ctx context.Context, cfg binlog.ReplicaClientConfig) (*binlog.GTIDSet, error) {
	applier := binlog.NewApplier(cfg.ExecutedGTIDs, &engineBinlogHandler{db: db})
	cfg.ExecutedGTIDs = applier.ExecutedGTIDs()
	if err := binlog.SyncFromSource(ctx, cfg, applier); err != nil {
		return applier.ExecutedGTIDs(), err
	}
	return applier.ExecutedGTIDs(), nil
}

type engineBinlogHandler struct {
	db *DB
}

func (h *engineBinlogHandler) OnQuery(ctx context.Context, _ string, sql string) error {
	trimmed := strings.TrimSpace(sql)
	if trimmed == "" || (strings.HasPrefix(trimmed, "/*") && strings.HasSuffix(trimmed, "*/")) {
		return nil
	}
	_, err := h.db.Exec(ctx, trimmed)
	return err
}

func (h *engineBinlogHandler) OnInsert(ctx context.Context, tm *binlog.TableMapEvent, row []interface{}) error {
	tbl, err := h.db.catalog.GetTable(tm.Table)
	if err != nil {
		return fmt.Errorf("binlog INSERT lookup table %q: %w", tm.Table, err)
	}
	if len(row) != len(tbl.Columns) {
		return fmt.Errorf("binlog INSERT on %q: row has %d cols, table has %d", tm.Table, len(row), len(tbl.Columns))
	}
	cols := make([]string, len(tbl.Columns))
	placeholders := make([]string, len(tbl.Columns))
	for i, c := range tbl.Columns {
		cols[i] = quoteBacktick(c.Name)
		placeholders[i] = "?"
	}
	stmt := fmt.Sprintf("REPLACE INTO %s (%s) VALUES (%s)",
		quoteBacktick(tbl.Name),
		strings.Join(cols, ", "),
		strings.Join(placeholders, ", "),
	)
	_, err = h.db.Exec(ctx, stmt, row...)
	return err
}

func (h *engineBinlogHandler) OnUpdate(ctx context.Context, tm *binlog.TableMapEvent, before, after []interface{}) error {
	tbl, err := h.db.catalog.GetTable(tm.Table)
	if err != nil {
		return fmt.Errorf("binlog UPDATE lookup table %q: %w", tm.Table, err)
	}
	if len(before) != len(tbl.Columns) || len(after) != len(tbl.Columns) {
		return fmt.Errorf("binlog UPDATE on %q: image length mismatch (before=%d after=%d cols=%d)", tm.Table, len(before), len(after), len(tbl.Columns))
	}
	setParts := make([]string, len(tbl.Columns))
	args := make([]interface{}, 0, len(tbl.Columns)*2)
	for i, c := range tbl.Columns {
		setParts[i] = quoteBacktick(c.Name) + " = ?"
		args = append(args, after[i])
	}
	whereClause, whereArgs := buildRowWhere(tbl, before)
	args = append(args, whereArgs...)
	stmt := fmt.Sprintf("UPDATE %s SET %s WHERE %s",
		quoteBacktick(tbl.Name),
		strings.Join(setParts, ", "),
		whereClause,
	)
	_, err = h.db.Exec(ctx, stmt, args...)
	return err
}

func (h *engineBinlogHandler) OnDelete(ctx context.Context, tm *binlog.TableMapEvent, row []interface{}) error {
	tbl, err := h.db.catalog.GetTable(tm.Table)
	if err != nil {
		return fmt.Errorf("binlog DELETE lookup table %q: %w", tm.Table, err)
	}
	if len(row) != len(tbl.Columns) {
		return fmt.Errorf("binlog DELETE on %q: row has %d cols, table has %d", tm.Table, len(row), len(tbl.Columns))
	}
	whereClause, whereArgs := buildRowWhere(tbl, row)
	stmt := fmt.Sprintf("DELETE FROM %s WHERE %s", quoteBacktick(tbl.Name), whereClause)
	_, err = h.db.Exec(ctx, stmt, whereArgs...)
	return err
}

// buildRowWhere constructs a WHERE predicate using the table's primary key
// columns when present (falling back to all columns), handling NULL values
// with IS NULL.
func buildRowWhere(tbl *catalog.TableDef, row []interface{}) (string, []interface{}) {
	colIdx := make(map[string]int, len(tbl.Columns))
	for i, c := range tbl.Columns {
		colIdx[strings.ToLower(c.Name)] = i
	}
	var idxs []int
	if len(tbl.PrimaryKey) > 0 {
		for _, pk := range tbl.PrimaryKey {
			if idx, ok := colIdx[strings.ToLower(pk)]; ok {
				idxs = append(idxs, idx)
			}
		}
	}
	if len(idxs) == 0 {
		for i := range tbl.Columns {
			idxs = append(idxs, i)
		}
	}
	parts := make([]string, 0, len(idxs))
	args := make([]interface{}, 0, len(idxs))
	for _, i := range idxs {
		col := quoteBacktick(tbl.Columns[i].Name)
		if row[i] == nil {
			parts = append(parts, col+" IS NULL")
		} else {
			parts = append(parts, col+" = ?")
			args = append(args, row[i])
		}
	}
	return strings.Join(parts, " AND "), args
}

func quoteBacktick(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
