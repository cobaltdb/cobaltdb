package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func replDump(t *testing.T, db *engine.DB, q string) string {
	t.Helper()
	rows, err := db.Query(context.Background(), q)
	if err != nil {
		return "ERR " + err.Error()
	}
	defer rows.Close()
	out := ""
	for rows.Next() {
		vals := make([]interface{}, len(rows.Columns()))
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out += fmt.Sprintf("%v\n", vals)
	}
	return out
}

// Statement-based replication ran a statement on the slave without its
// session: a user variable read NULL there, NOW(), UUID() and RAND() were
// evaluated again, time_zone and LAST_INSERT_ID() were the slave's, a
// value sql_mode = ” let through failed on the slave (which then retried
// it forever) and a temporary table was missing. A master with a WAL now
// ships what each transaction committed (rows and index entries, foreign
// key actions included) and DDL by its text; the slave logs the rows to its
// WAL, so they survive a reopen, and runs no events of its own.
func TestReplicationShipsCommittedRows(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	master := openReplicationMaster(t, dir, "async", 0)
	defer master.Close()
	slave := openReplicationSlave(t, dir, master.GetReplicationManager().ListenAddr())
	sess := engine.WithSession(ctx, engine.NewSession())
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(50), ts DATETIME(6), n INT, u VARCHAR(40), r DOUBLE, KEY kv (v))",
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id) ON DELETE CASCADE)",
		"INSERT INTO p VALUES (1), (2)", "INSERT INTO c VALUES (10, 1), (11, 2), (12, 1)",
		"SET @x = 42", "INSERT INTO t (v, n) VALUES ('uservar', @x)",
		"INSERT INTO t (v, ts) VALUES ('now', NOW(6))",
		"INSERT INTO t (v, u) VALUES ('uuid', UUID())",
		"INSERT INTO t (v, n) VALUES ('lastid', LAST_INSERT_ID())",
		"SET time_zone = '+05:00'", "INSERT INTO t (v, ts) VALUES ('tz', FROM_UNIXTIME(0))",
		"SET sql_mode = ''", "INSERT INTO t (v, n) VALUES ('lenient', 'abc')",
		"CREATE TEMPORARY TABLE tmp (a INT)", "INSERT INTO tmp VALUES (7)", "INSERT INTO t (v, n) SELECT 'fromtmp', a FROM tmp",
		"INSERT INTO t (v, r) VALUES ('rand', RAND())",
		"UPDATE t SET n = n + 1 WHERE v = 'uservar' LIMIT 1",
		"DELETE FROM p WHERE id = 1",
		"BEGIN", "INSERT INTO t (v) VALUES ('in-txn')", "UPDATE t SET v = 'in-txn2' WHERE v = 'in-txn'", "COMMIT",
		"BEGIN", "INSERT INTO t (v) VALUES ('rolled-back')", "ROLLBACK",
		"ALTER TABLE t ADD COLUMN extra INT DEFAULT 5",
		"INSERT INTO t (v) VALUES ('after-alter')",
		"CREATE EVENT ev ON SCHEDULE EVERY 1 SECOND DO INSERT INTO p VALUES (100 + FLOOR(RAND() * 1000000))",
	} {
		if _, err := master.Exec(sess, q); err != nil {
			t.Fatalf("master %s: %v", q, err)
		}
	}
	queries := []string{
		"SELECT id, v, CAST(ts AS CHAR), n, u, r, extra FROM t ORDER BY id",
		"SELECT * FROM c ORDER BY id",
		"SELECT * FROM p ORDER BY id",
		"SELECT id FROM t WHERE v = 'in-txn2'", // through index kv
		"SELECT COUNT(*) FROM tmp",
	}
	converged := func(slave *engine.DB) bool {
		for _, q := range queries {
			if replDump(t, master, q) != replDump(t, slave, q) {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(15 * time.Second)
	for replDump(t, master, "SELECT COUNT(*) FROM p WHERE id >= 100") == "[0]\n" && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond) // the event runs on the master
	}
	if _, err := master.Exec(ctx, "DROP EVENT ev"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond) // a run already started finishes and replicates
	for !converged(slave) && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	for _, q := range queries {
		if m, s := replDump(t, master, q), replDump(t, slave, q); m != s {
			t.Errorf("%s:\nmaster %s\nslave  %s", q, m, s)
		}
	}
	if got := replDump(t, master, "SELECT COUNT(*) FROM p WHERE id >= 100"); got == "[0]\n" {
		t.Errorf("the event did not run on the master: %s", got)
	}
	// A replica's sessions do not write (MySQL's read_only), except to
	// temporary tables.
	slaveSess := engine.WithSession(ctx, engine.NewSession())
	if _, err := slave.Exec(slaveSess, "INSERT INTO p VALUES (999)"); err == nil || !strings.Contains(err.Error(), "--read-only") {
		t.Errorf("a slave session wrote: %v", err)
	}
	if _, err := slave.Exec(slaveSess, "CREATE TEMPORARY TABLE scratch (a INT)"); err != nil {
		t.Errorf("temporary table on the slave: %v", err)
	}
	if got := replDump(t, slave, "SELECT @@read_only, @@super_read_only"); got != "[1 1]\n" {
		t.Errorf("slave @@read_only = %s", got)
	}
	if got := replDump(t, master, "SELECT @@read_only"); got != "[0]\n" {
		t.Errorf("master @@read_only = %s", got)
	}
	// The applied rows are durable on the slave.
	want := replDump(t, slave, queries[0])
	if err := slave.Close(); err != nil {
		t.Fatal(err)
	}
	opts := engine.DefaultOptions()
	reopened, err := engine.Open(filepath.Join(dir, "slave.db"), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := replDump(t, reopened, queries[0]); got != want {
		t.Errorf("after reopening the slave:\n%s\nwant\n%s", got, want)
	}
	if got := replDump(t, reopened, queries[3]); got != replDump(t, master, queries[3]) {
		t.Errorf("index lookup after reopen = %s", got)
	}
}

// A slave logged an applied commit's rows to its WAL record by record,
// each Append waiting for a group-commit fsync: a 1000-row INSERT took
// about ten seconds to apply, the master dropped the lagging slave, and
// the slave never caught up. The rows go to the WAL as one batch.
func TestReplicationBulkInsertKeepsUp(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	master := openReplicationMaster(t, dir, "async", 0)
	defer master.Close()
	slave := openReplicationSlave(t, dir, master.GetReplicationManager().ListenAddr())
	defer slave.Close()
	if _, err := master.Exec(ctx, "CREATE TABLE sb (id INT PRIMARY KEY AUTO_INCREMENT, k INT NOT NULL DEFAULT 0, c CHAR(120), KEY k_1 (k))"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for b := 0; b < 5; b++ {
		q := "INSERT INTO sb (k, c) VALUES "
		for i := 0; i < 1000; i++ {
			if i > 0 {
				q += ","
			}
			q += fmt.Sprintf("(%d, '%0120d')", (b*1000+i)*7%5000, i)
		}
		if _, err := master.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for time.Since(start) < 10*time.Second && replDump(t, slave, "SELECT COUNT(*), SUM(k) FROM sb") != replDump(t, master, "SELECT COUNT(*), SUM(k) FROM sb") {
		time.Sleep(50 * time.Millisecond)
	}
	if got, want := replDump(t, slave, "SELECT COUNT(*), SUM(k) FROM sb"), replDump(t, master, "SELECT COUNT(*), SUM(k) FROM sb"); got != want {
		t.Fatalf("slave %s, master %s after %v", got, want, time.Since(start))
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("5000 rows took %v to replicate", elapsed)
	}
}
