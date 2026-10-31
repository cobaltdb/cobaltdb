package engine

import (
	"context"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// consistentReadKey marks a context whose statement is already run by
// consistentRead (a UNION's branches), so they are not wrapped again.
type consistentReadKey struct{}

// consistentReadTries is how many times a read runs before it runs with
// writes excluded.
const consistentReadTries = 3

// consistentRead runs read so that it sees every commit (and every direct
// write statement) entirely or not at all: SELECT scans without the catalog
// lock while commits apply their rows one at a time, and it used to see
// part of a commit (ROUND-3 T4). read runs while no write to the tables it
// reads is applied, and runs again when one was; after consistentReadTries
// it runs with writes excluded (catalog.WithWritesExcluded). SELECT ... FOR
// UPDATE already holds writes off for its whole run.
func (db *DB) consistentRead(ctx context.Context, stmt query.Statement, read func(context.Context) error) error {
	if ctx.Value(consistentReadKey{}) != nil || isForUpdateStatement(stmt) {
		return read(ctx)
	}
	ctx = context.WithValue(ctx, consistentReadKey{}, true)
	tables := db.catalog.ReadTables(stmt)
	for try := 0; try < consistentReadTries; try++ {
		versions, ok := db.catalog.ReadVersions(tables)
		if !ok {
			continue
		}
		if err := read(ctx); err != nil {
			return err
		}
		if db.catalog.ReadVersionsUnchanged(tables, versions) {
			return nil
		}
	}
	return db.catalog.WithWritesExcluded(func() error { return read(ctx) })
}

func isForUpdateStatement(stmt query.Statement) bool {
	s, ok := stmt.(*query.SelectStmt)
	return ok && s.Locking != nil && s.Locking.Mode == "UPDATE"
}
