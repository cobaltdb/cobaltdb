package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/audit"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// errAdoptionInTransaction refuses an explicit REINDEX that would move
// unique indexes to prefix keys inside a transaction or a stored program:
// the move is published by persisting the database image, which needs every
// lock the enclosing statement or transaction may hold.
var errAdoptionInTransaction = errors.New("REINDEX of a table with unique indexes still keyed by whole values " +
	"(declared with column prefixes before prefixes were enforced) must run outside a transaction")

// adoptsPrefixKeys reports whether stmt is an explicit REINDEX (never REPAIR
// TABLE's, ReindexStmt.KeepKeyFormat) of tables holding unique indexes
// whose definitions name column prefixes but whose keys are whole values.
func (db *DB) adoptsPrefixKeys(stmt query.Statement) bool {
	s, ok := stmt.(*query.ReindexStmt)
	return ok && !s.KeepKeyFormat && db.catalog.HasLegacyPrefixIndexes(s.Name)
}

// reindexAdoptingPrefixKeys runs an explicit REINDEX that moves legacy
// unique prefix indexes to prefix keys (catalog.BeginPrefixAdoption) and
// publishes the move as one durable database image, or leaves the previous
// generation in place.
//
// Protocol. backupMu (hot backups and checkpoints wait or skip), flushMu
// (commits and autocommit statements, persistSchema), then the catalog's
// forUpdateMu and mu exclusively with the readers' apply guard open, are
// held from the rebuild until the outcome is decided, so no statement, commit
// or checkpoint reads or writes against a generation that may still be
// rolled back. The image is then written as persistSchema writes it (catalog
// tree, every tree, the WAL checkpoint or the WAL-less image flush), whose
// last step ends the storage journal's epoch (storage.CommitJournal: data
// file synced, then the journal emptied):
//
//   - nil: the new generation is durable; it is kept.
//   - storage.ErrImageCommitted: the image is durable but the WAL was not
//     cut; replaying the WAL over the new image is the ordinary checkpoint
//     case (replay is idempotent), so the generation is kept and reported as
//     saved, with the error.
//   - storage.ErrJournalCommitUnknown: the data file holds the new image but
//     whether the journal that rolls it back is gone is unknown, so a reopen
//     finds the old image or the new one, each whole. The new generation is
//     kept in memory (it matches the data file as written) while the
//     backend and the WAL refuse every write until the database is reopened,
//     and the error says the outcome is unknown.
//   - any other error came before the epoch ended (the journal is intact,
//     so a reopen rolls back to the image before the REINDEX): the previous
//     generation is restored in memory and the error says the indexes keep
//     whole-value keys. If restoring fails too, the storage refuses writes.
func (db *DB) reindexAdoptingPrefixKeys(ctx context.Context, s *query.ReindexStmt) (Result, error) {
	defer db.schemaChanges.Add(1)
	db.backupMu.Lock()
	defer db.backupMu.Unlock()
	db.flushMu.Lock()
	defer db.flushMu.Unlock()

	a, err := db.catalog.BeginPrefixAdoption(s.Name)
	if err != nil {
		return Result{}, err
	}
	err = db.persistAdoption(a)
	switch {
	case err == nil:
		a.Keep()
	case errors.Is(err, storage.ErrImageCommitted):
		a.Keep()
		err = fmt.Errorf("REINDEX: the unique indexes %v were saved with prefix keys, but the log could not be cut after them: %w", a.Adopted(), err)
	case errors.Is(err, storage.ErrJournalCommitUnknown):
		adopted := a.Adopted()
		a.Keep()
		db.failStorage(err)
		err = fmt.Errorf("REINDEX: the outcome is unknown: after a reopen the unique indexes %v hold either prefix keys "+
			"or their previous whole-value keys; writes are refused until the database is reopened: %w", adopted, err)
	default:
		adopted := a.Adopted()
		if rerr := a.Revert(); rerr != nil {
			db.failStorage(rerr)
			err = fmt.Errorf("REINDEX: saving the unique indexes %v with prefix keys failed and restoring them failed too; "+
				"writes are refused until the database is reopened, which rolls the file back to whole-value keys: %w",
				adopted, errors.Join(err, rerr))
			break
		}
		err = fmt.Errorf("REINDEX: saving the unique indexes %v with prefix keys failed; they keep whole-value keys: %w", adopted, err)
	}
	if db.auditLogger != nil {
		db.auditLogger.Log(audit.EventAdmin, auditUser(ctx), "REINDEX")
	}
	return Result{}, err
}

// persistAdoption writes the adoption's image the way persistSchema writes
// a DDL's (callers hold flushMu); an in-memory database has none.
func (db *DB) persistAdoption(a *catalog.PrefixAdoption) error {
	if db.path == ":memory:" || db.pool == nil {
		return nil
	}
	if err := a.Save(); err != nil {
		return err
	}
	if err := a.FlushTrees(); err != nil {
		return err
	}
	if db.wal != nil {
		return db.wal.Checkpoint(db.pool)
	}
	return storage.FlushConsistentImage(db.pool)
}

// failStorage makes the backend and the WAL refuse every later write until
// the database is reopened.
func (db *DB) failStorage(err error) {
	if db.backend != nil {
		storage.FailWrites(db.backend, err)
	}
	if db.wal != nil {
		_ = db.wal.Fail(err)
	}
}
