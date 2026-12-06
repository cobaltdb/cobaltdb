package integration

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// UNIQUE secondary indexes with column prefixes (P02 task #10): values are
// unique within the declared prefix, as MySQL 8.4 and 8.0 enforce them
// ("If you specify a prefix value for a column in a UNIQUE index, the
// column values must be unique within the prefix length",
// https://dev.mysql.com/doc/refman/8.4/en/create-index.html). A prefix
// counts characters for text types, also under a binary collation, and
// bytes for binary types; it is taken before the collation folds the
// value; NULL parts are exempt. Every expected error, value and row count
// below was observed on MySQL 8.4.13 and 8.0.46 (the pinned differential
// references) with the same statements.

// uniquePrefixStep is a statement and its outcome: dup is the MySQL 1062
// message ("" for success), affected the rows reported (-1: not checked),
// rows the rendered result of a SELECT.
type uniquePrefixStep struct {
	sql      string
	dup      string
	affected int64
	rows     string
}

// uniquePrefixModes runs f on an in-memory database (direct writes) and on
// a disk database (buffered writes, commit-time validation).
func uniquePrefixModes(t *testing.T, f func(t *testing.T, db *engine.DB, ctx context.Context)) {
	t.Helper()
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "up.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			f(t, db, engine.WithSession(context.Background(), engine.NewSession()))
		})
	}
}

func runUniquePrefixSteps(t *testing.T, db *engine.DB, ctx context.Context, steps []uniquePrefixStep) {
	t.Helper()
	for _, s := range steps {
		// CHECK TABLE returns its status as rows: compared like a query's
		// (run through Exec, its rows were never looked at).
		if strings.HasPrefix(s.sql, "SELECT") || strings.HasPrefix(s.sql, "SHOW") || strings.HasPrefix(s.sql, "CHECK") {
			if got := rowsToStr(t, db, ctx, s.sql); got != s.rows {
				t.Errorf("%s:\n got %q\nwant %q", s.sql, got, s.rows)
			}
			continue
		}
		res, err := db.Exec(ctx, s.sql)
		if s.dup == "" {
			if err != nil {
				t.Errorf("%s: %v", s.sql, err)
				continue
			}
			if s.affected >= 0 && res.RowsAffected != s.affected {
				t.Errorf("%s: %d rows affected, want %d", s.sql, res.RowsAffected, s.affected)
			}
			continue
		}
		var dup *catalog.DuplicateKeyError
		if !errors.As(err, &dup) {
			t.Errorf("%s: err %v, want %s", s.sql, err, s.dup)
			continue
		}
		if got := dup.MySQLMessage(); got != s.dup {
			t.Errorf("%s: %s, want %s", s.sql, got, s.dup)
		}
	}
}

// The P01-UNIQUE-PREFIX baseline case and every DDL form declaring a
// unique prefix key.
func TestUniquePrefixRejectsSharedPrefix(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE prefixes (s VARCHAR(20) COLLATE utf8mb4_bin, UNIQUE KEY u(s(3)))", affected: -1},
			{sql: "INSERT INTO prefixes VALUES ('abc-one')", affected: 1},
			{sql: "INSERT INTO prefixes VALUES ('abc-two')", dup: "Duplicate entry 'abc' for key 'prefixes.u'"},
			{sql: "SELECT COUNT(*) FROM prefixes", rows: "1"},
			// Characters, not bytes, under a binary collation.
			{sql: "INSERT INTO prefixes VALUES ('ééé-1')", affected: 1},
			{sql: "INSERT INTO prefixes VALUES ('ééé-2')", dup: "Duplicate entry 'ééé' for key 'prefixes.u'"},
			{sql: "INSERT INTO prefixes VALUES ('ABC-x')", affected: 1}, // binary collation: case counts
			{sql: "SELECT s FROM prefixes ORDER BY s", rows: "ABC-x;abc-one;ééé-1"},

			{sql: "CREATE TABLE ci1 (s VARCHAR(20))", affected: -1},
			{sql: "CREATE UNIQUE INDEX k1 ON ci1 (s(2))", affected: -1},
			{sql: "INSERT INTO ci1 VALUES ('xy1')", affected: 1},
			{sql: "INSERT INTO ci1 VALUES ('xy2')", dup: "Duplicate entry 'xy' for key 'ci1.k1'"},

			{sql: "CREATE TABLE ci2 (id INT PRIMARY KEY, s VARCHAR(20))", affected: -1},
			{sql: "ALTER TABLE ci2 ADD UNIQUE KEY k2 (s(2))", affected: -1},
			{sql: "INSERT INTO ci2 VALUES (1, 'xy1')", affected: 1},
			{sql: "INSERT INTO ci2 VALUES (2, 'xy2')", dup: "Duplicate entry 'xy' for key 'ci2.k2'"},

			{sql: "CREATE TABLE ci3 (s VARCHAR(20), CONSTRAINT k3 UNIQUE (s(2)))", affected: -1},
			{sql: "INSERT INTO ci3 VALUES ('xy1')", affected: 1},
			{sql: "INSERT INTO ci3 VALUES ('xy2')", dup: "Duplicate entry 'xy' for key 'ci3.k3'"},

			// A prefix as long as the column is the whole column.
			{sql: "CREATE TABLE whole (s VARCHAR(3), UNIQUE KEY w (s(3)))", affected: -1},
			{sql: "INSERT INTO whole VALUES ('ab'), ('abc')", affected: 2},
		})
	})
}

// Case- and accent-insensitive collations compare the prefix folded, the
// prefix taken first ('ß' is one character of unicode_ci's 'ss'); PAD
// SPACE collations ignore its trailing spaces, NO PAD (0900) ones do not.
func TestUniquePrefixUnderCollations(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE g (s VARCHAR(20) COLLATE utf8mb4_general_ci, UNIQUE KEY u(s(3)))", affected: -1},
			{sql: "INSERT INTO g VALUES ('ABC-x')", affected: 1},
			{sql: "INSERT INTO g VALUES ('abc-y')", dup: "Duplicate entry 'abc' for key 'g.u'"},
			{sql: "INSERT INTO g VALUES ('ab')", affected: 1},
			{sql: "INSERT INTO g VALUES ('ab ')", dup: "Duplicate entry 'ab ' for key 'g.u'"},
			{sql: "INSERT INTO g VALUES ('àbd1')", affected: 1},
			{sql: "INSERT INTO g VALUES ('abd2')", dup: "Duplicate entry 'abd' for key 'g.u'"},

			{sql: "CREATE TABLE a (s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, UNIQUE KEY u(s(3)))", affected: -1},
			{sql: "INSERT INTO a VALUES ('ab')", affected: 1},
			{sql: "INSERT INTO a VALUES ('ab ')", affected: 1},
			{sql: "INSERT INTO a VALUES ('àbc1')", affected: 1},
			{sql: "INSERT INTO a VALUES ('ABC2')", dup: "Duplicate entry 'ABC' for key 'a.u'"},

			{sql: "CREATE TABLE u (s VARCHAR(20) COLLATE utf8mb4_unicode_ci, UNIQUE KEY k(s(1)))", affected: -1},
			{sql: "INSERT INTO u VALUES ('ßa')", affected: 1},
			{sql: "INSERT INTO u VALUES ('ss')", affected: 1},
			{sql: "INSERT INTO u VALUES ('sa')", dup: "Duplicate entry 's' for key 'u.k'"},

			{sql: "CREATE TABLE h (s VARCHAR(10) COLLATE utf8mb4_turkish_ci, UNIQUE KEY k(s(2)))", affected: -1},
			{sql: "INSERT INTO h VALUES ('Ia')", affected: 1},
			{sql: "INSERT INTO h VALUES ('ıa')", dup: "Duplicate entry 'ıa' for key 'h.k'"},
			{sql: "INSERT INTO h VALUES ('ia')", affected: 1},
		})
	})
}

// Binary types count bytes: 'é' is two of VARBINARY's three.
func TestUniquePrefixBinaryBytesAndLobs(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE v (s VARBINARY(20), UNIQUE KEY k(s(3)))", affected: -1},
			{sql: "INSERT INTO v VALUES ('éa1')", affected: 1},
			{sql: "INSERT INTO v VALUES ('éb2')", affected: 1},
			{sql: "INSERT INTO v VALUES ('éa2')", dup: "Duplicate entry 'éa' for key 'v.k'"},
			{sql: "SELECT COUNT(*) FROM v", rows: "2"},

			{sql: "CREATE TABLE b (s BLOB, UNIQUE KEY k(s(2)))", affected: -1},
			{sql: "INSERT INTO b VALUES ('xy1')", affected: 1},
			{sql: "INSERT INTO b VALUES ('xy2')", dup: "Duplicate entry 'xy' for key 'b.k'"},

			{sql: "CREATE TABLE t (s TEXT, UNIQUE KEY k(s(3)))", affected: -1},
			{sql: "INSERT INTO t VALUES ('xyz1'), ('xyz2')", dup: "Duplicate entry 'xyz' for key 't.k'"},
			{sql: "SELECT COUNT(*) FROM t", rows: "0"},
			{sql: "INSERT INTO t VALUES ('xyz1'), ('xya')", affected: 2},
		})
	})
}

// A multi-row INSERT refused for a shared prefix takes back every index
// entry its earlier rows wrote, so the table takes each prefix again: the
// direct path (in-memory databases) used to keep the earlier rows'
// unique entries, refusing the prefix for good on an empty table.
func TestUniquePrefixFailedBatchRetrySameTable(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(20), n INT, UNIQUE KEY u (s(3)), UNIQUE KEY un (n))", affected: -1},
			{sql: "INSERT INTO t VALUES (1, 'abc-one', 1), (2, 'abc-two', 2)", dup: "Duplicate entry 'abc' for key 't.u'"},
			{sql: "SELECT COUNT(*) FROM t", rows: "0"},
			{sql: "INSERT INTO t VALUES (3, 'abc-three', 1)", affected: 1},
			{sql: "INSERT INTO t VALUES (4, 'xyz-1', 4), (5, 'qrs-1', 5), (6, 'xyz-2', 6)", dup: "Duplicate entry 'xyz' for key 't.u'"},
			{sql: "INSERT INTO t VALUES (7, 'xyz-3', 4)", affected: 1},
			{sql: "INSERT INTO t VALUES (8, 'qrs-2', 5)", affected: 1},
			{sql: "SELECT id, s, n FROM t ORDER BY id", rows: "3|abc-three|1;7|xyz-3|4;8|qrs-2|5"},
			{sql: "SELECT id FROM t WHERE s = 'qrs-2'", rows: "8"},
			{sql: "CHECK TABLE t", rows: "cobaltdb.t|check|status|OK"},
		})
	})
}

// The same with an ordinary whole-value UNIQUE key and no prefix key
// (#33): the direct path's undo restored the rows but left the earlier
// rows' unique entries, so an empty table refused the value for good.
func TestUniqueFailedBatchRetrySameTable(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(20), UNIQUE KEY u (s))", affected: -1},
			{sql: "INSERT INTO t VALUES (1, 'x'), (2, 'x')", dup: "Duplicate entry 'x' for key 't.u'"},
			{sql: "SELECT COUNT(*) FROM t", rows: "0"},
			{sql: "CHECK TABLE t", rows: "cobaltdb.t|check|status|OK"},
			{sql: "INSERT INTO t VALUES (3, 'x')", affected: 1},
			{sql: "INSERT INTO t VALUES (4, 'y'), (5, 'z'), (6, 'y')", dup: "Duplicate entry 'y' for key 't.u'"},
			{sql: "SELECT COUNT(*) FROM t", rows: "1"},
			{sql: "INSERT INTO t VALUES (7, 'y')", affected: 1},
			{sql: "INSERT INTO t VALUES (8, 'z')", affected: 1},
			{sql: "SELECT id, s FROM t ORDER BY id", rows: "3|x;7|y;8|z"},
			{sql: "SELECT id FROM t WHERE s = 'z'", rows: "8"},
			{sql: "SELECT id FROM t WHERE s = 'x'", rows: "3"},
			{sql: "INSERT INTO t VALUES (9, 'z')", dup: "Duplicate entry 'z' for key 't.u'"},
			{sql: "CHECK TABLE t", rows: "cobaltdb.t|check|status|OK"},
		})
	})
}

// INSERT IGNORE of a row sharing a prefix skips it with a duplicate-key
// warning on both write paths.
func TestUniquePrefixIgnoreWarns(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE w (id INT PRIMARY KEY, s VARCHAR(20), UNIQUE KEY u (s(3)))", affected: -1},
			{sql: "INSERT INTO w VALUES (1, 'abc-one')", affected: 1},
			{sql: "INSERT IGNORE INTO w VALUES (2, 'abc-two'), (3, 'mno-1'), (4, 'mno-2')", affected: 1},
		})
		// One 1062 warning per skipped row, in MySQL's words (the MySQL
		// protocol's condition formatter, which this test binary links).
		got := rowsToStr(t, db, ctx, "SHOW WARNINGS")
		want := "Warning|1062|Duplicate entry 'abc' for key 'w.u';" +
			"Warning|1062|Duplicate entry 'mno' for key 'w.u'"
		if got != want {
			t.Fatalf("SHOW WARNINGS after INSERT IGNORE:\n got %q\nwant %q", got, want)
		}
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "SELECT id, s FROM w ORDER BY id", rows: "1|abc-one;3|mno-1"},
			{sql: "CHECK TABLE w", rows: "cobaltdb.w|check|status|OK"},
		})
	})
}

// Compound keys: rows with a NULL part never collide; the other parts
// are compared whole or by their prefixes.
func TestUniquePrefixCompoundNullableKey(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE c (a INT NULL, s VARCHAR(10), UNIQUE KEY k(a, s(2)))", affected: -1},
			{sql: "INSERT INTO c VALUES (NULL, 'abX'), (NULL, 'abY')", affected: 2},
			{sql: "INSERT INTO c VALUES (1, 'abX')", affected: 1},
			{sql: "INSERT INTO c VALUES (1, 'abY')", dup: "Duplicate entry '1-ab' for key 'c.k'"},
			{sql: "INSERT INTO c VALUES (2, 'abY')", affected: 1},
			{sql: "INSERT INTO c VALUES (1, NULL), (1, NULL)", affected: 2},
			{sql: "SELECT COUNT(*) FROM c", rows: "6"},
		})
	})
}

// UPDATE keeps a row's own prefix, refuses another row's, and IGNORE,
// REPLACE and ON DUPLICATE KEY UPDATE find the row holding the prefix.
func TestUniquePrefixUpdateIgnoreReplaceUpsert(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE r (id INT PRIMARY KEY, s VARCHAR(20), UNIQUE KEY k(s(3)))", affected: -1},
			{sql: "INSERT INTO r VALUES (1, 'abc-one'), (2, 'xyz')", affected: 2},
			{sql: "UPDATE r SET s = 'xyz-2' WHERE id = 1", dup: "Duplicate entry 'xyz' for key 'r.k'"},
			{sql: "UPDATE r SET s = 'abc-same' WHERE id = 1", affected: 1},
			{sql: "SELECT id, s FROM r ORDER BY id", rows: "1|abc-same;2|xyz"},

			{sql: "INSERT IGNORE INTO r VALUES (3, 'abc-ignored'), (4, 'qrs')", affected: 1},

			{sql: "REPLACE INTO r VALUES (5, 'abc-two')", affected: 2},
			{sql: "SELECT id, s FROM r ORDER BY id", rows: "2|xyz;4|qrs;5|abc-two"},
			{sql: "REPLACE INTO r VALUES (4, 'abc-2')", affected: 3}, // the id and the prefix holders
			{sql: "SELECT id, s FROM r ORDER BY id", rows: "2|xyz;4|abc-2"},
			{sql: "INSERT INTO r VALUES (5, 'abc-two'), (8, 'qrs')", dup: "Duplicate entry 'abc' for key 'r.k'"},
			{sql: "REPLACE INTO r VALUES (5, 'abc-two'), (8, 'qrs')", affected: 3},

			{sql: "INSERT INTO r VALUES (6, 'abc-three') ON DUPLICATE KEY UPDATE s = 'abc-upd'", affected: 2},
			{sql: "SELECT id, s FROM r ORDER BY id", rows: "2|xyz;5|abc-upd;8|qrs"},
			{sql: "INSERT INTO r VALUES (7, 'qrs-new') ON DUPLICATE KEY UPDATE s = VALUES(s)", affected: 2},
			{sql: "SELECT id, s FROM r ORDER BY id", rows: "2|xyz;5|abc-upd;8|qrs-new"},
		})
	})
}

// DDL over rows that share a prefix fails with the duplicate and leaves
// no index behind; a longer prefix that separates them succeeds.
func TestUniquePrefixDDLOverExistingDuplicates(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		runUniquePrefixSteps(t, db, ctx, []uniquePrefixStep{
			{sql: "CREATE TABLE d (id INT PRIMARY KEY, s VARCHAR(20))", affected: -1},
			{sql: "INSERT INTO d VALUES (1, 'abc-one'), (2, 'abc-two'), (3, 'q')", affected: 3},
			{sql: "ALTER TABLE d ADD UNIQUE KEY k (s(3))", dup: "Duplicate entry 'abc' for key 'd.k'"},
			{sql: "CREATE UNIQUE INDEX k2 ON d (s(3))", dup: "Duplicate entry 'abc' for key 'd.k2'"},
			{sql: "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_NAME = 'd' AND INDEX_NAME <> 'PRIMARY'", rows: "0"},
			{sql: "INSERT INTO d VALUES (4, 'abc-three')", affected: 1},
			{sql: "DELETE FROM d WHERE id = 4", affected: 1},
			{sql: "ALTER TABLE d ADD UNIQUE KEY k3 (s(5))", affected: -1},
			{sql: "SELECT id, s FROM d ORDER BY id", rows: "1|abc-one;2|abc-two;3|q"},
			{sql: "INSERT INTO d VALUES (5, 'abc-onX')", dup: "Duplicate entry 'abc-o' for key 'd.k3'"},
		})
	})
}

// Reads stay full-value: lookups, IN lists, ranges, LIKE, counts, ordered
// limits, MIN/MAX and DML predicates on the prefixed column return what
// the same table without the index returns.
func TestUniquePrefixPredicateParity(t *testing.T) {
	uniquePrefixModes(t, func(t *testing.T, db *engine.DB, ctx context.Context) {
		for _, tbl := range []string{"pi", "pn"} {
			key := ", UNIQUE KEY k (s(3))"
			if tbl == "pn" {
				key = ""
			}
			mustExec(t, db, ctx, "CREATE TABLE "+tbl+" (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_general_ci"+key+")")
			mustExec(t, db, ctx, "INSERT INTO "+tbl+" VALUES (1, 'abc-one'), (2, 'xyz'), (3, 'Qrs-1'), (4, 'mno'), (5, NULL), (6, 'abd')")
		}
		queries := []string{
			"SELECT id FROM %s WHERE s = 'abc-one'",
			"SELECT id FROM %s WHERE s = 'abc'",
			"SELECT id FROM %s WHERE s = 'ABC-ONE'",
			"SELECT id FROM %s WHERE s = 'abc-two'",
			"SELECT id FROM %s WHERE s IN ('abc-two', 'xyz', 'qrs-1', 'mnop')",
			"SELECT id FROM %s WHERE s >= 'abc-o' AND s < 'abd'",
			"SELECT id FROM %s WHERE s > 'abc' ORDER BY s LIMIT 2",
			"SELECT id FROM %s WHERE s LIKE 'ab%%'",
			"SELECT COUNT(*) FROM %s WHERE s = 'abc-one'",
			"SELECT COUNT(*) FROM %s WHERE s = 'abc-onx'",
			"SELECT COUNT(*) FROM %s WHERE s BETWEEN 'a' AND 'n'",
			"SELECT id FROM %s ORDER BY s DESC LIMIT 3",
			"SELECT id FROM %s ORDER BY s LIMIT 3",
			"SELECT MIN(s), MAX(s) FROM %s",
			"SELECT id FROM %s WHERE s = 'mno' OR s = 'xy'",
			"SELECT p.id FROM %[1]s p JOIN %[1]s q ON q.s = p.s WHERE q.id = 1",
			"SELECT id FROM %s WHERE s IN (SELECT 'abc-one' UNION SELECT 'xyz2')",
		}
		for _, q := range queries {
			got, gerr := idxOrderedRows(db, ctx, fmt.Sprintf(q, "pi"), nil)
			want, werr := idxOrderedRows(db, ctx, fmt.Sprintf(q, "pn"), nil)
			if got != want || errStr(gerr) != errStr(werr) {
				t.Errorf("%s: indexed %q %v, plain %q %v", q, got, gerr, want, werr)
			}
		}
		for _, tbl := range []string{"pi", "pn"} {
			mustExec(t, db, ctx, "UPDATE "+tbl+" SET s = 'abc-uno' WHERE s = 'abc-one'")
			mustExec(t, db, ctx, "UPDATE "+tbl+" SET id = id + 10 WHERE s = 'abc'")
			mustExec(t, db, ctx, "DELETE FROM "+tbl+" WHERE s = 'xyz-1'")
			mustExec(t, db, ctx, "DELETE FROM "+tbl+" WHERE s = 'mno'")
		}
		got, _ := idxOrderedRows(db, ctx, "SELECT id, s FROM pi ORDER BY id", nil)
		want, _ := idxOrderedRows(db, ctx, "SELECT id, s FROM pn ORDER BY id", nil)
		if got != want {
			t.Errorf("after DML: indexed %q, plain %q", got, want)
		}
	})
}

// A transaction's prefix is held for the others: a second writer of the
// same prefix waits for the first and fails if it commits, succeeds if it
// rolls back; a rollback frees the prefix for the transaction itself.
func TestUniquePrefixConcurrentWriters(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "cw.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, s VARCHAR(20), UNIQUE KEY k (s(3)))")

	for _, commit := range []bool{true, false} {
		mustExec(t, db, ctx, "DELETE FROM w")
		tx1, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx1.Exec(ctx, "INSERT INTO w VALUES (1, 'abc-1')"); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var err2 error
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err2 = db.Exec(ctx, "INSERT INTO w VALUES (2, 'abc-2')")
		}()
		time.Sleep(200 * time.Millisecond) // the second writer waits for the prefix
		if commit {
			err = tx1.Commit()
		} else {
			err = tx1.Rollback()
		}
		if err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		var dup *catalog.DuplicateKeyError
		switch {
		case commit && (!errors.As(err2, &dup) || dup.MySQLMessage() != "Duplicate entry 'abc' for key 'w.k'"):
			t.Errorf("after the first writer committed: %v, want the duplicate", err2)
		case !commit && err2 != nil:
			t.Errorf("after the first writer rolled back: %v", err2)
		}
		if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM w"); got != "1" {
			t.Errorf("commit=%v: %s rows, want 1", commit, got)
		}
	}

	// Many writers of one prefix at once: exactly one row lands.
	mustExec(t, db, ctx, "DELETE FROM w")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = db.Exec(ctx, fmt.Sprintf("INSERT INTO w VALUES (%d, 'zzz-%d')", 100+i, i))
		}(i)
	}
	wg.Wait()
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM w WHERE s LIKE 'zzz%'"); got != "1" {
		t.Errorf("concurrent writers of one prefix left %s rows, want 1", got)
	}

	// Rollback inside a transaction frees the prefix.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO w VALUES (200, 'qqq-1')"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO w VALUES (201, 'qqq-2')"); err == nil {
		t.Error("second row of one prefix in a transaction accepted")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "INSERT INTO w VALUES (202, 'qqq-3')")
}

// The prefix keys survive a clean reopen and a crash (WAL replay rebuilds
// the index with them): the same statements give the same results.
func TestUniquePrefixReopenAndCrash(t *testing.T) {
	ctx := context.Background()
	opts := func() *engine.Options {
		return &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}}
	}
	results := map[bool]string{}
	for _, crash := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "rc.db")
		db, err := engine.Open(path, opts())
		if err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, ctx, "CREATE TABLE rc (id INT PRIMARY KEY, s VARCHAR(20), UNIQUE KEY k (s(3)))")
		mustExec(t, db, ctx, "INSERT INTO rc VALUES (1, 'abc-one')")
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, ctx, "INSERT INTO rc VALUES (2, 'xyz-one'), (3, 'mno')")
		mustExec(t, db, ctx, "UPDATE rc SET s = 'qrs' WHERE id = 3")
		reopen := path
		if crash {
			reopen = copyForCrash(t, path)
		} else {
			_ = db.Close()
		}
		r, err := engine.Open(reopen, opts())
		if err != nil {
			t.Fatalf("crash=%v reopen: %v", crash, err)
		}
		var out []string
		for _, q := range []string{"INSERT INTO rc VALUES (4, 'abc-two')", "INSERT INTO rc VALUES (5, 'xyz-two')", "INSERT INTO rc VALUES (6, 'mno-two')", "INSERT INTO rc VALUES (7, 'qrs-two')"} {
			_, err := r.Exec(ctx, q)
			out = append(out, errStr(err))
		}
		rows, err := idxOrderedRows(r, ctx, "SELECT id, s FROM rc ORDER BY id", nil)
		out = append(out, rows+errStr(err))
		results[crash] = strings.Join(out, " | ")
		_ = r.Close()
		if crash {
			_ = db.Close()
		}
	}
	if results[false] != results[true] {
		t.Errorf("clean: %s\ncrash: %s", results[false], results[true])
	}
	if !strings.Contains(results[false], "mno-two") || strings.Count(results[false], "UNIQUE constraint failed") != 3 {
		t.Errorf("reopened: %s; want three duplicates and the row mno-two", results[false])
	}
}
