package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// TestCrashRecoveryMatchesCleanShutdown runs each scenario's statements
// after a checkpoint, then opens the database once after a clean Close and
// once from a copy of its files taken without closing (a crash, replayed
// from the WAL), and requires the same results. It found that after a
// crash the AUTO_INCREMENT counter lagged the replayed rows (the next
// INSERT hit a duplicate key), a row written before ALTER TABLE ... DROP
// COLUMN was replayed in the old column layout, the rows of a dropped
// table came back in a new table of the same name, and materialized views
// (like triggers, procedures, policies and full-text and vector indexes)
// created since the last checkpoint were gone; and that the row ids of a
// table without a primary key restarted below the replayed rows.
func TestCrashRecoveryMatchesCleanShutdown(t *testing.T) {
	runCrashScenarios(t, func() *engine.Options {
		return &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}}
	})
}

// The same with encryption at rest and page compression: the WAL and pages
// go through AEAD and zlib, so recovery takes other code paths.
func TestCrashRecoveryEncryptedAndCompressed(t *testing.T) {
	if testing.Short() {
		t.Skip("slow: every scenario twice per storage mode")
	}
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	t.Run("encrypted", func(t *testing.T) {
		runCrashScenarios(t, func() *engine.Options {
			o := &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}}
			o.Security.EncryptionKey = key
			return o
		})
	})
	t.Run("compressed", func(t *testing.T) {
		runCrashScenarios(t, func() *engine.Options {
			o := &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}}
			o.PageCompression.Config = storage.DefaultCompressionConfig()
			return o
		})
	})
}

type crashScenario struct {
	setup, after []string
	checks       []string
}

func runCrashScenarios(t *testing.T, opts func() *engine.Options) {
	scenarios := map[string]crashScenario{
		"autoinc": {
			setup:  []string{"CREATE TABLE a (id INT PRIMARY KEY AUTO_INCREMENT, v TEXT)", "INSERT INTO a (v) VALUES ('x')"},
			after:  []string{"INSERT INTO a (v) VALUES ('y'), ('z')", "DELETE FROM a WHERE v = 'z'"},
			checks: []string{"SELECT id, v FROM a ORDER BY id", "INSERT INTO a (v) VALUES ('w')", "SELECT id, v FROM a ORDER BY id"},
		},
		"partition-exchange": {
			// EXCHANGE PARTITION swaps a partition's tree with a table's,
			// COALESCE and ADD PARTITION PARTITIONS move every row of a
			// LINEAR HASH table, and RANGE/LIST COLUMNS route by tuples.
			setup: []string{"CREATE TABLE xa (a INT, b INT, PRIMARY KEY (a, b), KEY kb (b)) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (10, 10), PARTITION p1 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
				"CREATE TABLE xb (a INT, b INT, PRIMARY KEY (a, b), KEY kb (b))",
				"CREATE TABLE xh (a INT) PARTITION BY LINEAR HASH(a) PARTITIONS 3",
				"CREATE TABLE xl (a INT, b CHAR(1)) PARTITION BY LIST COLUMNS (a, b) (PARTITION p0 VALUES IN ((1, 'x')), PARTITION p1 VALUES IN ((1, 'y')))",
				"INSERT INTO xa VALUES (1, 1), (20, 20)", "INSERT INTO xb VALUES (2, 2), (3, 30)", "INSERT INTO xh VALUES (1), (2), (3), (4), (5)"},
			after: []string{"ALTER TABLE xa EXCHANGE PARTITION p0 WITH TABLE xb", "INSERT INTO xb VALUES (4, 4)",
				"ALTER TABLE xh COALESCE PARTITION 1", "ALTER TABLE xh ADD PARTITION PARTITIONS 2", "INSERT INTO xh VALUES (6)",
				"INSERT INTO xl VALUES (1, 'x'), (1, 'y')"},
			checks: []string{"SELECT a, b FROM xa ORDER BY a", "SELECT a FROM xa WHERE b = 30", "SELECT a, b FROM xb ORDER BY a", "SELECT a FROM xb WHERE b = 1",
				"SELECT a FROM xh PARTITION (p3) ORDER BY a", "SELECT COUNT(*) FROM xh", "SHOW CREATE TABLE xh",
				"SELECT b FROM xl PARTITION (p1)", "SHOW CREATE TABLE xl"},
		},
		"partition-column-ddl": {
			// Column DDL and CREATE INDEX on a partitioned table rewrite
			// and read its partition trees (they used the table's own).
			setup: []string{"CREATE TABLE pc (id INT NOT NULL, a INT, b VARCHAR(5), PRIMARY KEY (id)) PARTITION BY HASH(id) PARTITIONS 3",
				"INSERT INTO pc VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z')"},
			after: []string{"ALTER TABLE pc ADD COLUMN d INT DEFAULT 7", "ALTER TABLE pc DROP COLUMN b", "ALTER TABLE pc MODIFY a VARCHAR(10)",
				"CREATE INDEX ia ON pc (a)", "INSERT INTO pc VALUES (4, '4', 8)", "ALTER TABLE pc DROP PRIMARY KEY", "INSERT INTO pc VALUES (4, '5', 9)"},
			checks: []string{"SELECT * FROM pc ORDER BY id", "SELECT id FROM pc WHERE a = '2'", "CHECK TABLE pc"},
		},
		"partition-move": {
			// An UPDATE moving rows between partitions writes two trees (a
			// tombstone in the old one, the row in the new one); ADD and
			// TRUNCATE PARTITION are DDL. After a crash the rows must be in
			// the partitions a clean shutdown leaves them in.
			setup: []string{"CREATE TABLE pm (id INT NOT NULL, c INT NOT NULL, PRIMARY KEY (id, c)) PARTITION BY RANGE (c) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (20))",
				"INSERT INTO pm VALUES (1, 1), (2, 2), (3, 15)"},
			after: []string{"UPDATE pm SET c = 12 WHERE id = 1", "ALTER TABLE pm ADD PARTITION (PARTITION p3 VALUES LESS THAN (30))",
				"UPDATE pm SET c = 25 WHERE id = 3", "INSERT INTO pm VALUES (4, 5)", "ALTER TABLE pm TRUNCATE PARTITION p1"},
			checks: []string{"SELECT id, c FROM pm ORDER BY id",
				"SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'pm' ORDER BY PARTITION_ORDINAL_POSITION",
				"INSERT INTO pm VALUES (5, 3)", "SELECT id, c FROM pm ORDER BY id"},
		},
		"exact-decimal": {
			// DECIMAL values past float64 and BIGINT UNSIGNED past BIGINT
			// replay from the WAL with every digit.
			setup: []string{"CREATE TABLE xd (id INT PRIMARY KEY, amt DECIMAL(36,18), u BIGINT UNSIGNED, KEY ka (amt))",
				"INSERT INTO xd VALUES (1, 1.123456789012345678, 18446744073709551615)"},
			after: []string{"INSERT INTO xd VALUES (2, 123456789.123456789012345678, 9223372036854775808)",
				"UPDATE xd SET amt = amt + 0.000000000000000001 WHERE id = 1"},
			checks: []string{"SELECT id, CAST(amt AS CHAR), u FROM xd ORDER BY id", "SELECT id FROM xd WHERE amt = 1.123456789012345679",
				"SELECT CAST(SUM(amt) AS CHAR) FROM xd"},
		},
		"repartition": {
			// ALTER TABLE ... PARTITION BY and REMOVE PARTITIONING move
			// every row to new trees; writes after them go to the new layout.
			setup: []string{"CREATE TABLE rp (id INT PRIMARY KEY, g INT, KEY kg (g))",
				"INSERT INTO rp VALUES (1, 1), (2, 2), (3, 3)",
				"CREATE TABLE rq (id INT, c INT, PRIMARY KEY (id, c)) PARTITION BY RANGE (c) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN MAXVALUE)",
				"INSERT INTO rq VALUES (1, 1), (2, 20)"},
			after: []string{"ALTER TABLE rp PARTITION BY HASH (id) PARTITIONS 2", "INSERT INTO rp VALUES (4, 4)", "DELETE FROM rp WHERE id = 1",
				"ALTER TABLE rq REMOVE PARTITIONING", "INSERT INTO rq VALUES (3, 30)", "UPDATE rq SET c = 2 WHERE id = 2"},
			checks: []string{"SELECT id, g FROM rp ORDER BY id", "SELECT id FROM rp PARTITION (p0) ORDER BY id", "SELECT id FROM rp WHERE g = 4",
				"SELECT id, c FROM rq ORDER BY id", "INSERT INTO rq VALUES (5, 5)", "SELECT COUNT(*) FROM rq"},
		},
		"keyless": {
			// Row ids of a table without a primary key come from the
			// AUTO_INCREMENT counter too; after a crash it lagged the
			// replayed rows and the next INSERT was a duplicate key.
			setup:  []string{"CREATE TABLE kl (x INT, y TEXT)", "INSERT INTO kl VALUES (1, 'a')"},
			after:  []string{"INSERT INTO kl VALUES (2, 'b'), (3, 'c')"},
			checks: []string{"INSERT INTO kl VALUES (4, 'd')", "SELECT x, y FROM kl ORDER BY x"},
		},
		"composite-autoinc": {
			setup:  []string{"CREATE TABLE ca (id INT NOT NULL AUTO_INCREMENT, k INT NOT NULL, PRIMARY KEY (id, k))", "INSERT INTO ca (k) VALUES (1)"},
			after:  []string{"INSERT INTO ca (k) VALUES (2), (3)"},
			checks: []string{"INSERT INTO ca (k) VALUES (4)", "SELECT id, k FROM ca ORDER BY id"},
		},
		"non-key-autoinc": {
			setup:  []string{"CREATE TABLE nk (id CHAR(3) PRIMARY KEY, n INT NOT NULL AUTO_INCREMENT, UNIQUE KEY (n))", "INSERT INTO nk (id) VALUES ('a')"},
			after:  []string{"INSERT INTO nk (id) VALUES ('b'), ('c')"},
			checks: []string{"INSERT INTO nk (id) VALUES ('d')", "SELECT id, n FROM nk ORDER BY n"},
		},
		"trigger": {
			setup: []string{"CREATE TABLE t (id INT PRIMARY KEY, v INT)", "CREATE TABLE lg (id INT PRIMARY KEY AUTO_INCREMENT, m TEXT)",
				"CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW INSERT INTO lg (m) VALUES (CONCAT('i', NEW.id))"},
			after:  []string{"INSERT INTO t VALUES (1, 1)", "BEGIN", "INSERT INTO t VALUES (2, 2)", "COMMIT"},
			checks: []string{"SELECT id FROM t ORDER BY id", "SELECT m FROM lg ORDER BY id"},
		},
		"unique-index": {
			setup:  []string{"CREATE TABLE u (id INT PRIMARY KEY, e VARCHAR(20) UNIQUE, k INT, KEY kk (k))", "INSERT INTO u VALUES (1, 'a', 1)"},
			after:  []string{"UPDATE u SET e = 'b', k = 5 WHERE id = 1", "INSERT INTO u VALUES (2, 'a', 5)"},
			checks: []string{"SELECT id FROM u WHERE e = 'a'", "SELECT id FROM u WHERE k = 5 ORDER BY id", "INSERT INTO u VALUES (3, 'b', 0)"},
		},
		"alter": {
			setup:  []string{"CREATE TABLE al (id INT PRIMARY KEY, v INT)", "INSERT INTO al VALUES (1, 1)"},
			after:  []string{"ALTER TABLE al ADD COLUMN w INT DEFAULT 7", "INSERT INTO al VALUES (2, 2, 3)", "ALTER TABLE al DROP COLUMN v"},
			checks: []string{"SELECT * FROM al ORDER BY id"},
		},
		"replace-upsert": {
			setup:  []string{"CREATE TABLE r (id INT PRIMARY KEY, v INT, u INT UNIQUE)", "INSERT INTO r VALUES (1, 1, 1), (2, 2, 2)"},
			after:  []string{"REPLACE INTO r VALUES (3, 3, 1)", "INSERT INTO r VALUES (2, 9, 9) ON DUPLICATE KEY UPDATE v = v + 100"},
			checks: []string{"SELECT id, v, u FROM r ORDER BY id"},
		},
		"vector": {
			setup:  []string{"CREATE TABLE vv (id INT PRIMARY KEY, e VECTOR(2))", "CREATE VECTOR INDEX vi ON vv (e)", "INSERT INTO vv VALUES (1, '[1,0]')"},
			after:  []string{"INSERT INTO vv VALUES (2, '[0,1]')", "DELETE FROM vv WHERE id = 1"},
			checks: []string{"SELECT id FROM vv ORDER BY id"},
		},
		"savepoint": {
			setup:  []string{"CREATE TABLE sp (id INT PRIMARY KEY, v INT)"},
			after:  []string{"BEGIN", "INSERT INTO sp VALUES (1, 1)", "SAVEPOINT a", "INSERT INTO sp VALUES (2, 2)", "ROLLBACK TO SAVEPOINT a", "INSERT INTO sp VALUES (3, 3)", "COMMIT"},
			checks: []string{"SELECT id FROM sp ORDER BY id"},
		},
		"pk-change": {
			setup:  []string{"CREATE TABLE pk (id INT PRIMARY KEY, v INT, KEY kv (v))", "INSERT INTO pk VALUES (1, 1), (2, 2)"},
			after:  []string{"UPDATE pk SET id = id + 10", "UPDATE pk SET v = 5 WHERE id = 11"},
			checks: []string{"SELECT id, v FROM pk ORDER BY id", "SELECT id FROM pk WHERE v = 5", "SELECT id FROM pk WHERE id = 1"},
		},
		"index-ddl": {
			setup:  []string{"CREATE TABLE ix (id INT PRIMARY KEY, v INT)", "INSERT INTO ix VALUES (1, 1)"},
			after:  []string{"INSERT INTO ix VALUES (2, 1)", "CREATE INDEX iv ON ix (v)", "INSERT INTO ix VALUES (3, 1)", "UPDATE ix SET v = 2 WHERE id = 1"},
			checks: []string{"SELECT id FROM ix WHERE v = 1 ORDER BY id", "SELECT id FROM ix WHERE v = 2"},
		},
		"drop-recreate": {
			setup:  []string{"CREATE TABLE dr (id INT PRIMARY KEY, v INT)", "INSERT INTO dr VALUES (1, 1)"},
			after:  []string{"INSERT INTO dr VALUES (2, 2)", "DROP TABLE dr", "CREATE TABLE dr (id INT PRIMARY KEY, w TEXT)", "INSERT INTO dr VALUES (5, 'x')"},
			checks: []string{"SELECT * FROM dr ORDER BY id"},
		},
		"rename-truncate": {
			setup:  []string{"CREATE TABLE rn (id INT PRIMARY KEY, v INT)", "INSERT INTO rn VALUES (1, 1)", "CREATE TABLE tr (id INT PRIMARY KEY)", "INSERT INTO tr VALUES (1), (2)"},
			after:  []string{"INSERT INTO rn VALUES (2, 2)", "RENAME TABLE rn TO rn2", "INSERT INTO rn2 VALUES (3, 3)", "TRUNCATE TABLE tr", "INSERT INTO tr VALUES (9)"},
			checks: []string{"SELECT id FROM rn2 ORDER BY id", "SELECT id FROM tr ORDER BY id"},
		},
		"generated-json": {
			setup:  []string{"CREATE TABLE gj (id INT PRIMARY KEY, a INT, b INT AS (a * 2) STORED, j JSON)"},
			after:  []string{"INSERT INTO gj (id, a, j) VALUES (1, 4, '{\"k\": [1, 2]}')", "UPDATE gj SET a = 5 WHERE id = 1"},
			checks: []string{"SELECT id, a, b, JSON_EXTRACT(j, '$.k[1]') FROM gj"},
		},
		"fts-mv-proc": {
			setup: []string{"CREATE TABLE doc (id INT PRIMARY KEY, body TEXT, FULLTEXT KEY fb (body))", "INSERT INTO doc VALUES (1, 'hello world')",
				"CREATE PROCEDURE addd(i INT) BEGIN INSERT INTO doc VALUES (i, 'from proc'); END"},
			after:  []string{"INSERT INTO doc VALUES (2, 'cobalt db')", "CALL addd(3)", "CREATE MATERIALIZED VIEW mv AS SELECT COUNT(*) AS n FROM doc"},
			checks: []string{"SELECT id FROM doc WHERE MATCH(body) AGAINST ('cobalt')", "SELECT n FROM mv", "SELECT COUNT(*) FROM doc"},
		},
		"collation": {
			setup:  []string{"CREATE TABLE ci (id INT PRIMARY KEY, e VARCHAR(20) COLLATE utf8mb4_general_ci UNIQUE)"},
			after:  []string{"INSERT INTO ci VALUES (1, 'Ann')", "UPDATE ci SET e = 'Bob' WHERE id = 1", "INSERT INTO ci VALUES (2, 'ann')"},
			checks: []string{"SELECT id FROM ci WHERE e = 'BOB'", "INSERT INTO ci VALUES (3, 'ANN')"},
		},
		"catalog-objects": {
			setup: []string{"CREATE TABLE ob (id INT PRIMARY KEY, v INT, e VECTOR(2))", "INSERT INTO ob VALUES (1, 1, '[1,0]')"},
			after: []string{"CREATE TRIGGER obt BEFORE INSERT ON ob FOR EACH ROW SET NEW.v = NEW.v * 10",
				"CREATE PROCEDURE obp() BEGIN INSERT INTO ob VALUES (5, 5, '[0,1]'); END",
				"CREATE FULLTEXT INDEX obf ON ob (v)", "CREATE VECTOR INDEX obv ON ob (e)", "CREATE VIEW obview AS SELECT id FROM ob"},
			checks: []string{"CALL obp()", "SELECT id, v FROM ob ORDER BY id", "SELECT COUNT(*) FROM obview",
				"SELECT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'ob' ORDER BY INDEX_NAME"},
		},
		"index-count": {
			// COUNT(*) by index entries must not list rows deleted before
			// the crash (the index's sorted key set after replay).
			setup:  []string{"CREATE TABLE io (id INT PRIMARY KEY, oid INT NOT NULL, qty INT NOT NULL, KEY ko (oid))", "INSERT INTO io VALUES (1, 7, 1), (2, 7, 2), (3, 8, 3)"},
			after:  []string{"INSERT INTO io VALUES (4, 7, 4), (5, 7, 5)", "DELETE FROM io WHERE id IN (2, 4)", "BEGIN", "INSERT INTO io VALUES (6, 7, 6)", "DELETE FROM io WHERE id = 1", "COMMIT", "DELETE FROM io WHERE oid = 8"},
			checks: []string{"SELECT COUNT(*) FROM io WHERE oid = 7", "SELECT COUNT(*) FROM io WHERE oid + 0 = 7", "SELECT COUNT(*) FROM io WHERE oid = 8"},
		},
		"txn-mixed": {
			setup:  []string{"CREATE TABLE m (id INT PRIMARY KEY, v INT)", "INSERT INTO m VALUES (1, 1), (2, 2)"},
			after:  []string{"BEGIN", "UPDATE m SET id = 10 WHERE id = 1", "DELETE FROM m WHERE id = 2", "INSERT INTO m VALUES (3, 3)", "COMMIT", "BEGIN", "INSERT INTO m VALUES (4, 4)", "ROLLBACK"},
			checks: []string{"SELECT id, v FROM m ORDER BY id"},
		},
	}
	ctx := context.Background()
	for name, sc := range scenarios {
		results := map[bool]string{}
		for _, crash := range []bool{false, true} {
			path := filepath.Join(t.TempDir(), "c.db")
			db, err := engine.Open(path, opts())
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range sc.setup {
				mustExec(t, db, ctx, s)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			for _, s := range sc.after {
				if _, err := db.Exec(ctx, s); err != nil {
					t.Fatalf("%s: %s: %v", name, s, err)
				}
			}
			reopenPath := path
			if crash {
				reopenPath = copyForCrash(t, path)
			} else {
				_ = db.Close()
			}
			r, err := engine.Open(reopenPath, opts())
			if err != nil {
				t.Fatalf("%s crash=%v reopen: %v", name, crash, err)
			}
			var out []string
			for _, q := range sc.checks {
				if strings.HasPrefix(q, "SELECT") {
					got, err := idxDiffRows(r, ctx, q, nil)
					out = append(out, got+errStr(err))
				} else {
					_, err := r.Exec(ctx, q)
					out = append(out, "exec:"+errStr(err))
				}
			}
			results[crash] = strings.Join(out, " | ")
			_ = r.Close()
			if crash {
				_ = db.Close()
			}
		}
		if results[false] != results[true] {
			t.Errorf("%s:\n clean: %s\n crash: %s", name, results[false], results[true])
		} else {
			t.Logf("%s ok: %s", name, results[false])
		}
	}
}

// errStr renders an error for comparison ("" for none).
func errStr(err error) string {
	if err != nil {
		return "ERR(" + err.Error() + ")"
	}
	return ""
}

// A transaction's writes must not outlive it in a crash, even when a
// checkpoint (scheduled every few minutes, or on WAL size) runs while it
// is open. DELETE on a partitioned table was applied to the partition
// trees at once (other writes are buffered until COMMIT), so a checkpoint
// made an uncommitted delete durable: after a crash the row was gone.
func TestUncommittedWritesDoNotSurviveCheckpointAndCrash(t *testing.T) {
	ctx := context.Background()
	for _, midCheckpoint := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "u.db")
		db, err := engine.Open(path, &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}})
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{
			"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
			"CREATE TABLE pt (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))",
			"CREATE TABLE par (id INT PRIMARY KEY)",
			"CREATE TABLE ch (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES par(id) ON DELETE CASCADE)",
			"INSERT INTO t VALUES (1, 1)", "INSERT INTO pt VALUES (1, 1), (50, 1)",
			"INSERT INTO par VALUES (1)", "INSERT INTO ch VALUES (10, 1)",
		} {
			mustExec(t, db, ctx, s)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{"UPDATE t SET v = 99", "INSERT INTO t VALUES (2, 2)", "DELETE FROM pt WHERE id = 50",
			"UPDATE pt SET v = 99", "DELETE FROM par WHERE id = 1"} {
			if _, err := tx.Exec(ctx, s); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
		if midCheckpoint {
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
		r, err := engine.Open(copyForCrash(t, path), nil)
		if err != nil {
			t.Fatal(err)
		}
		for q, want := range map[string]string{
			"SELECT id, v FROM t ORDER BY id": "1|1", "SELECT id, v FROM pt ORDER BY id": "1|1;50|1",
			"SELECT id FROM ch": "10", "SELECT id FROM par": "1",
		} {
			if got := rowsToStr(t, r, ctx, q); got != want {
				t.Errorf("checkpoint=%v %s = %q, want %q", midCheckpoint, q, got, want)
			}
		}
		_ = r.Close()
		_ = tx.Rollback()
		_ = db.Close()
	}
}
