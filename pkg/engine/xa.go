package engine

import (
	"context"
	"encoding/hex"
	"sort"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// XA transactions (MySQL's XA START/END/PREPARE/COMMIT/ROLLBACK/RECOVER;
// .NET's TransactionScope reaches them through MySqlConnector, so
// nopCommerce's installer runs every write inside one). A session's branch
// is an ordinary transaction while ACTIVE or IDLE; XA PREPARE detaches it
// from the session (Catalog.ParkTransaction) into the server's prepared
// branches, which XA COMMIT or XA ROLLBACK of any session ends and XA
// RECOVER lists, as MySQL does. Prepared branches live in memory: unlike
// MySQL's, they do not survive a restart.

// XAError is one of MySQL's XA errors (1397-1400, 1440), with its SQLSTATE.
type XAError struct {
	Code     uint16
	SQLState string
	Msg      string
}

func (e *XAError) Error() string { return e.Msg }

func xaNotFound() error {
	return &XAError{Code: 1397, SQLState: "XAE04", Msg: "XAER_NOTA: Unknown XID"}
}

func xaInvalid() error {
	return &XAError{Code: 1398, SQLState: "XAE05", Msg: "XAER_INVAL: Invalid arguments (or unsupported command)"}
}

func xaWrongState(state string) error {
	return &XAError{Code: 1399, SQLState: "XAE07", Msg: "XAER_RMFAIL: The command cannot be executed when global transaction is in the  " + state + " state"}
}

func xaOutside() error {
	return &XAError{Code: 1400, SQLState: "XAE09", Msg: "XAER_OUTSIDE: Some work is done outside global transaction"}
}

func xaDuplicate() error {
	return &XAError{Code: 1440, SQLState: "XAE08", Msg: "XAER_DUPID: The XID already exists"}
}

// xaBranch is a session's XA transaction before XA PREPARE.
type xaBranch struct {
	xid  query.XID
	idle bool // after XA END
}

func (b *xaBranch) state() string {
	if b.idle {
		return "IDLE"
	}
	return "ACTIVE"
}

// xaPrepared holds the prepared branches by XID key.
type xaPrepared struct {
	mu       sync.Mutex
	branches map[string]xaPreparedBranch
}

type xaPreparedBranch struct {
	xid   query.XID
	txnID uint64
}

func (s *Session) xaBranchNow() *xaBranch {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.xa
}

func (s *Session) setXABranch(b *xaBranch) {
	s.mu.Lock()
	s.xa = b
	s.mu.Unlock()
}

// xaRefusesStatement is the error MySQL gives a statement that would end
// or begin a transaction while the session's XA branch is ACTIVE or IDLE
// (BEGIN, COMMIT, ROLLBACK and the implicitly committing statements).
func xaRefusesStatement(sess *Session, stmt query.Statement) error {
	b := sess.xaBranchNow()
	if b == nil {
		return nil
	}
	if b.idle {
		// After XA END only SET and table-less SELECTs run (MySQL).
		switch s := stmt.(type) {
		case *query.XAStmt, *query.SetVarStmt:
			return nil
		case *query.SelectStmt:
			if s.From == nil && len(s.Joins) == 0 {
				return nil
			}
		}
		return xaWrongState(b.state())
	}
	switch s := stmt.(type) {
	case *query.BeginStmt, *query.CommitStmt:
		return xaWrongState(b.state())
	case *query.RollbackStmt:
		if s.ToSavepoint == "" {
			return xaWrongState(b.state())
		}
	}
	if causesImplicitCommit(stmt) {
		return xaWrongState(b.state())
	}
	return nil
}

func (db *DB) executeXA(ctx context.Context, s *query.XAStmt) (Result, error) {
	sess := sessionFrom(ctx)
	if sess == nil || s.Unsupported {
		return Result{}, xaInvalid()
	}
	b := sess.xaBranchNow()
	key := s.XID.Key()
	switch s.Action {
	case "START":
		if b != nil {
			return Result{}, xaWrongState(b.state())
		}
		if db.catalog.IsTransactionActive() {
			return Result{}, xaOutside()
		}
		db.xa.mu.Lock()
		_, dup := db.xa.branches[key]
		db.xa.mu.Unlock()
		if dup {
			return Result{}, xaDuplicate()
		}
		if _, err := db.execute(ctx, "", &query.BeginStmt{}, nil); err != nil {
			return Result{}, err
		}
		sess.setXABranch(&xaBranch{xid: s.XID})
		return Result{}, nil
	case "END":
		if b == nil {
			return Result{}, xaWrongState("NON-EXISTING")
		}
		if b.xid.Key() != key {
			return Result{}, xaNotFound()
		}
		if b.idle {
			return Result{}, xaWrongState(b.state())
		}
		sess.setXABranch(&xaBranch{xid: b.xid, idle: true})
		return Result{}, nil
	case "PREPARE":
		if b == nil {
			return Result{}, xaWrongState("NON-EXISTING")
		}
		if b.xid.Key() != key {
			return Result{}, xaNotFound()
		}
		if !b.idle {
			return Result{}, xaWrongState(b.state())
		}
		txnID, err := db.catalog.ParkTransaction()
		if err != nil {
			return Result{}, err
		}
		db.xa.mu.Lock()
		if db.xa.branches == nil {
			db.xa.branches = map[string]xaPreparedBranch{}
		}
		db.xa.branches[key] = xaPreparedBranch{xid: b.xid, txnID: txnID}
		db.xa.mu.Unlock()
		sess.setXABranch(nil)
		sess.transactionEnded()
		return Result{}, nil
	case "COMMIT", "ROLLBACK":
		end := query.Statement(&query.CommitStmt{})
		if s.Action == "ROLLBACK" {
			end = &query.RollbackStmt{}
		}
		if b != nil {
			// The session's own branch, not prepared yet. A prepared one
			// is committed by XA COMMIT with or without ONE PHASE (MySQL).
			if b.xid.Key() != key {
				return Result{}, xaNotFound()
			}
			if !b.idle || (s.Action == "COMMIT" && !s.OnePhase) {
				return Result{}, xaWrongState(b.state())
			}
			sess.setXABranch(nil)
			sess.transactionEnded()
			return db.execute(ctx, "", end, nil)
		}
		if db.catalog.IsTransactionActive() {
			return Result{}, xaOutside()
		}
		db.xa.mu.Lock()
		pb, ok := db.xa.branches[key]
		delete(db.xa.branches, key)
		db.xa.mu.Unlock()
		if !ok {
			return Result{}, xaNotFound()
		}
		if found, err := db.catalog.UnparkTransaction(pb.txnID); err != nil || !found {
			if err == nil {
				err = xaNotFound()
			}
			return Result{}, err
		}
		return db.execute(ctx, "", end, nil)
	}
	return Result{}, xaInvalid()
}

// xaRecoverRows is XA RECOVER's result: the prepared branches.
func (db *DB) xaRecoverRows(ctx context.Context, s *query.XAStmt) (*Rows, error) {
	db.xa.mu.Lock()
	branches := make([]xaPreparedBranch, 0, len(db.xa.branches))
	for _, b := range db.xa.branches {
		branches = append(branches, b)
	}
	db.xa.mu.Unlock()
	sort.Slice(branches, func(i, j int) bool { return branches[i].txnID < branches[j].txnID })
	rows := make([][]interface{}, 0, len(branches))
	for _, b := range branches {
		data := b.xid.Gtrid + b.xid.Bqual
		if s.ConvertXID {
			data = "0x" + hex.EncodeToString([]byte(data))
		}
		rows = append(rows, []interface{}{b.xid.FormatID, int64(len(b.xid.Gtrid)), int64(len(b.xid.Bqual)), data})
	}
	return db.query(ctx, "", literalRowsQuery([]string{"formatID", "gtrid_length", "bqual_length", "data"}, rows), nil)
}
