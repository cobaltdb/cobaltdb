package catalog

import (
	"context"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// InsertRecords counts the rows an INSERT or REPLACE reads from its VALUES
// or SELECT (MySQL's info "Records: n"), skipped rows included. The first
// INSERT run with it claims it; inserts of trigger bodies and other nested
// statements do not count.
type InsertRecords struct {
	N     int64
	owner *query.InsertStmt
}

type insertRecordsKey struct{}

// WithInsertRecords returns ctx with r, which the INSERT run with it fills.
func WithInsertRecords(ctx context.Context, r *InsertRecords) context.Context {
	return context.WithValue(ctx, insertRecordsKey{}, r)
}

// claimInsertRecords is the counter of stmt's rows, nil when ctx has none
// or another statement claimed it; a statement that runs again (a restart
// after a row lock wait) counts from zero.
func claimInsertRecords(ctx context.Context, stmt *query.InsertStmt) *InsertRecords {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(insertRecordsKey{}).(*InsertRecords)
	if r == nil || (r.owner != nil && r.owner != stmt) {
		return nil
	}
	r.owner = stmt
	r.N = 0
	return r
}
