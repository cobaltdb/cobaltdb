package binlog

import (
	"context"
	"fmt"
)

// ApplyHandler receives decoded DDL/DML events from an Applier.
type ApplyHandler interface {
	OnQuery(ctx context.Context, schema, query string) error
	OnInsert(ctx context.Context, tm *TableMapEvent, row []interface{}) error
	OnUpdate(ctx context.Context, tm *TableMapEvent, before, after []interface{}) error
	OnDelete(ctx context.Context, tm *TableMapEvent, row []interface{}) error
}

// Applier decodes and applies MySQL v4 binlog events in order while tracking
// executed GTIDs for idempotent replay (duplicate GTIDs are skipped).
type Applier struct {
	executed    *GTIDSet
	handler     ApplyHandler
	tables      map[uint64]*TableMapEvent
	curUUID     string
	curGNO      uint64
	explicitTxn bool
	skipCurrent bool
}

// NewApplier returns an Applier backed by handler. If executed is nil, a fresh
// empty GTIDSet is allocated.
func NewApplier(executed *GTIDSet, handler ApplyHandler) *Applier {
	if executed == nil {
		executed = NewGTIDSet()
	}
	return &Applier{
		executed: executed,
		handler:  handler,
		tables:   make(map[uint64]*TableMapEvent),
	}
}

// ExecutedGTIDs returns the set of GTIDs applied so far.
func (a *Applier) ExecutedGTIDs() *GTIDSet {
	return a.executed
}

// ApplyEvent decodes and applies a single verified MySQL v4 binlog event.
func (a *Applier) ApplyEvent(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := EventBody(ev)
	if err != nil {
		return err
	}
	switch ev.Type {
	case EventFormatDescription, EventRotate:
		return nil
	case EventGTIDLog:
		u, gno, ok := decodeGTIDBody(body)
		if !ok {
			return fmt.Errorf("malformed GTID_LOG_EVENT")
		}
		a.explicitTxn = false
		a.curUUID = u
		a.curGNO = gno
		a.skipCurrent = a.executed.Contains(u, gno)
		return nil
	case EventTableMap:
		if a.skipCurrent {
			return nil
		}
		tm, err := DecodeTableMapBody(body)
		if err != nil {
			return err
		}
		a.tables[tm.TableID] = tm
		return nil
	case EventQuery:
		qe, err := DecodeQueryBody(body)
		if err != nil {
			return err
		}
		var finished bool
		a.explicitTxn, finished = queryTransactionBoundary(qe.Query, a.explicitTxn)
		if a.skipCurrent {
			if finished {
				a.finishTxn(false)
			}
			return nil
		}
		if a.explicitTxn && !finished {
			_, begin := queryTransactionBoundary(qe.Query, false)
			if !begin {
				return nil
			}
		}
		if a.handler != nil {
			if err := a.handler.OnQuery(ctx, qe.Schema, qe.Query); err != nil {
				return err
			}
		}
		if finished {
			a.finishTxn(true)
		}
		return nil
	case EventWriteRowsV2, EventUpdateRowsV2, EventDeleteRowsV2:
		if a.skipCurrent {
			return nil
		}
		if len(body) < 6 {
			return fmt.Errorf("truncated rows event body")
		}
		tableID := readUint48(body[0:6])
		tm := a.tables[tableID]
		re, err := DecodeRowsV2Body(ev.Type, body, tm)
		if err != nil {
			return err
		}
		if a.handler != nil {
			switch ev.Type {
			case EventWriteRowsV2:
				for _, row := range re.Rows {
					if err := a.handler.OnInsert(ctx, tm, row); err != nil {
						return err
					}
				}
			case EventUpdateRowsV2:
				for i := range re.Rows {
					if err := a.handler.OnUpdate(ctx, tm, re.BeforeRows[i], re.Rows[i]); err != nil {
						return err
					}
				}
			case EventDeleteRowsV2:
				for _, row := range re.Rows {
					if err := a.handler.OnDelete(ctx, tm, row); err != nil {
						return err
					}
				}
			}
		}
		return nil
	case EventXID:
		applied := !a.skipCurrent
		a.finishTxn(applied)
		return nil
	default:
		return nil
	}
}

func (a *Applier) finishTxn(recordGTID bool) {
	if recordGTID && a.curUUID != "" && a.curGNO > 0 {
		a.executed.Add(a.curUUID, a.curGNO)
	}
	a.curUUID = ""
	a.curGNO = 0
	a.skipCurrent = false
	a.explicitTxn = false
}

// ApplySegment streams and applies verified events from a single binlog segment,
// skipping GTIDs already present in the Applier's executed set.
func (a *Applier) ApplySegment(ctx context.Context, path string, startPos uint32) error {
	return StreamEvents(path, startPos, a.executed, func(ev Event) error {
		return a.ApplyEvent(ctx, ev)
	})
}

// ApplyIndex streams and applies verified events across all segments listed in
// <dir>/<baseName>.index in order, skipping GTIDs already present in the
// Applier's executed set.
func (a *Applier) ApplyIndex(ctx context.Context, dir, baseName string) error {
	return StreamIndex(dir, baseName, a.executed, func(_ string, ev Event) error {
		return a.ApplyEvent(ctx, ev)
	})
}
