package catalog

import (
	"fmt"
	"hash/fnv"
	"strings"
)

// BinlogRowSchema describes the table identity and declared column types for a
// decoded row passed to pkg/binlog's ROW-format event writer.
type BinlogRowSchema struct {
	TableID uint64
	Table   string
	Columns []string
	Types   []string
}

// DecodeBinlogRow decodes a serialized table row value (from
// ReplicatedRowOp.Value) using the table's current catalog definition.
// deleted reports whether the versioned row is a soft-delete tombstone
// (Version.DeletedAt > 0), allowing callers to emit DELETE_ROWS_EVENTv2 with
// the row's full pre-image.
func (c *Catalog) DecodeBinlogRow(treeName string, value []byte) (schema BinlogRowSchema, row []interface{}, deleted bool, err error) {
	tableName := logicalTreeName(treeName)
	c.mu.RLock()
	tbl := c.tables[strings.ToLower(tableName)]
	if tbl == nil {
		tbl = c.tables[tableName]
	}
	if tbl == nil {
		c.mu.RUnlock()
		return BinlogRowSchema{}, nil, false, fmt.Errorf("table %q not found for binlog row decode", tableName)
	}
	cols := make([]string, len(tbl.Columns))
	types := make([]string, len(tbl.Columns))
	for i, col := range tbl.Columns {
		cols[i] = col.Name
		types[i] = col.Type
	}
	resolvedName := tbl.Name
	c.mu.RUnlock()

	vrow, err := decodeVersionedRow(value, len(cols))
	if err != nil {
		return BinlogRowSchema{}, nil, false, fmt.Errorf("decode binlog row for %q: %w", resolvedName, err)
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.ToLower(resolvedName)))
	return BinlogRowSchema{
		TableID: h.Sum64(),
		Table:   resolvedName,
		Columns: cols,
		Types:   types,
	}, vrow.Data, vrow.Version.DeletedAt > 0, nil
}
