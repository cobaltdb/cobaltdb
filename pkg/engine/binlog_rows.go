package engine

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

type binlogRowSchemaAlias = catalog.BinlogRowSchema

var binlogRowWriters atomic.Pointer[map[*DB]*binlog.Writer]

// SetBinlogWriter attaches a live MySQL v4 binlog.Writer to db and enables
// transaction row-write capture when replication is not already capturing.
func (db *DB) SetBinlogWriter(w *binlog.Writer) {
	if db == nil {
		return
	}
	db.replMu.Lock()
	var next map[*DB]*binlog.Writer
	if cur := binlogRowWriters.Load(); cur != nil {
		next = make(map[*DB]*binlog.Writer, len(*cur)+1)
		for k, v := range *cur {
			if k != db {
				next[k] = v
			}
		}
	} else {
		next = make(map[*DB]*binlog.Writer, 1)
	}
	if w != nil {
		next[db] = w
	}
	binlogRowWriters.Store(&next)
	db.replMu.Unlock()

	if db.replicationMasterManager() == nil {
		db.catalog.SetReplicationCapture(w != nil)
	}
}

// BinlogWriter returns the live binlog.Writer attached to db, or nil.
func (db *DB) BinlogWriter() *binlog.Writer {
	if db == nil {
		return nil
	}
	cur := binlogRowWriters.Load()
	if cur == nil {
		return nil
	}
	return (*cur)[db]
}

// FlushCommittedBinlogRows drains the calling goroutine's committed row ops
// from the catalog and writes them to the attached binlog.Writer. Index writes
// are skipped. When a master replication manager is active, this is a no-op so
// committed ops are never stolen from replication.
//
// Returns the number of binlog transactions emitted.
func (db *DB) FlushCommittedBinlogRows(schemaName string) (int, error) {
	bw := db.BinlogWriter()
	if bw == nil || db.replicationMasterManager() != nil {
		return 0, nil
	}
	commit := db.catalog.TakeCommittedReplication()
	if commit == nil || len(commit.Ops) == 0 {
		return 0, nil
	}
	ts := time.Now().UTC()
	emitted := 0
	type decodedOp struct {
		tree    string
		key     string
		schema  binlogRowSchemaAlias
		row     []interface{}
		deleted bool
	}
	ops := make([]decodedOp, 0, len(commit.Ops))
	for _, op := range commit.Ops {
		if op.Index {
			continue
		}
		if op.Deleted {
			// Hard delete without pre-image: emit a GTID-tagged comment marker
			// so consumers retain GTID continuity.
			msg := fmt.Sprintf("/* DELETE %s key=%q */", op.Tree, op.Key)
			if _, err := bw.WriteQuery(schemaName, msg, ts); err != nil {
				return emitted, err
			}
			emitted++
			continue
		}
		schema, row, isTombstone, err := db.catalog.DecodeBinlogRow(op.Tree, op.Value)
		if err != nil {
			return emitted, err
		}
		ops = append(ops, decodedOp{
			tree:    op.Tree,
			key:     op.Key,
			schema:  schema,
			row:     row,
			deleted: isTombstone,
		})
	}
	// Pair a tombstone immediately followed by a live write to the same
	// (tree, key) into a single UPDATE_ROWS_EVENTv2 with before/after images.
	const maxTableID48 = (uint64(1) << 48) - 1
	for i := 0; i < len(ops); i++ {
		cur := ops[i]
		tableID := cur.schema.TableID & maxTableID48
		if tableID == 0 {
			tableID = 1
		}
		if cur.deleted && i+1 < len(ops) && !ops[i+1].deleted && ops[i+1].tree == cur.tree && ops[i+1].key == cur.key {
			after := ops[i+1]
			cols, beforeNorm := buildBinlogColumns(cur.schema.Types, cur.row)
			_, afterNorm := buildBinlogColumns(after.schema.Types, after.row)
			if _, err := bw.WriteUpdateRow(tableID, schemaName, cur.schema.Table, cols, beforeNorm, afterNorm, uint64(i+1), ts); err != nil {
				return emitted, err
			}
			emitted++
			i++
			continue
		}
		cols, normRow := buildBinlogColumns(cur.schema.Types, cur.row)
		if cur.deleted {
			if _, err := bw.WriteDeleteRow(tableID, schemaName, cur.schema.Table, cols, normRow, uint64(i+1), ts); err != nil {
				return emitted, err
			}
		} else {
			if _, err := bw.WriteInsertRow(tableID, schemaName, cur.schema.Table, cols, normRow, uint64(i+1), ts); err != nil {
				return emitted, err
			}
		}
		emitted++
	}
	return emitted, nil
}

func buildBinlogColumns(declaredTypes []string, row []interface{}) ([]binlog.ColumnSpec, []interface{}) {
	cols := make([]binlog.ColumnSpec, len(declaredTypes))
	norm := make([]interface{}, len(row))
	for i, dt := range declaredTypes {
		v := row[i]
		upper := strings.ToUpper(strings.TrimSpace(dt))
		switch {
		case strings.Contains(upper, "INT"):
			cols[i] = binlog.ColumnSpec{Type: binlog.ColumnTypeLongLong}
			norm[i] = coerceBinlogInt(v)
		case strings.Contains(upper, "DOUBLE") || strings.Contains(upper, "FLOAT") || strings.Contains(upper, "REAL"):
			cols[i] = binlog.ColumnSpec{Type: binlog.ColumnTypeDouble}
			norm[i] = coerceBinlogFloat(v)
		case strings.Contains(upper, "BLOB") || strings.Contains(upper, "BINARY"):
			cols[i] = binlog.ColumnSpec{Type: binlog.ColumnTypeBlob, Metadata: []byte{4}}
			norm[i] = coerceBinlogBlob(v)
		default:
			cols[i] = binlog.ColumnSpec{Type: binlog.ColumnTypeVarchar, Metadata: []byte{0xff, 0xff}}
			if v == nil {
				norm[i] = nil
			} else {
				norm[i] = fmt.Sprint(v)
			}
		}
	}
	return cols, norm
}

func coerceBinlogInt(v interface{}) interface{} {
	if v == nil {
		return nil
	}
	switch n := v.(type) {
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case uint64:
		return int64(n)
	case float64:
		return int64(n)
	default:
		return nil
	}
}

func coerceBinlogFloat(v interface{}) interface{} {
	if v == nil {
		return nil
	}
	switch f := v.(type) {
	case float64:
		return f
	case float32:
		return float64(f)
	case int64:
		return float64(f)
	case int:
		return float64(f)
	default:
		return nil
	}
}

func coerceBinlogBlob(v interface{}) interface{} {
	if v == nil {
		return nil
	}
	switch b := v.(type) {
	case []byte:
		return b
	case string:
		return []byte(b)
	default:
		return []byte(fmt.Sprint(v))
	}
}
