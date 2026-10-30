package integration

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// LOCK TABLES and FLUSH TABLES WITH READ LOCK were no-ops (FLUSH did not
// even parse), so mysqldump's default mode - LOCK TABLES every table READ,
// dump, UNLOCK TABLES - copied tables from different moments while the
// server took writes, and mysqldump --lock-all-tables failed. A table lock
// now holds back other sessions' writes to the table (statements and the
// COMMIT of buffered writes) until it is released; reads go on.
func TestTableLocksHoldBackWriters(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE a (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "CREATE TABLE b (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (1, 0)")
	dumpSess := engine.NewSession()
	dumper := engine.WithSession(ctx, dumpSess)
	writer := engine.WithSession(ctx, engine.NewSession())

	write := func(sql string) chan error {
		done := make(chan error, 1)
		go func() {
			_, err := db.Exec(writer, sql)
			done <- err
		}()
		return done
	}
	blocked := func(done chan error, what string) {
		t.Helper()
		select {
		case err := <-done:
			t.Fatalf("%s ran while the table was locked: %v", what, err)
		case <-time.After(150 * time.Millisecond):
		}
	}
	finished := func(done chan error, what string) {
		t.Helper()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s still waits after UNLOCK TABLES", what)
		}
	}

	mustExec(t, db, dumper, "LOCK TABLES `a` READ /*!32311 LOCAL */, b AS x WRITE")
	done := write("UPDATE a SET v = v + 1 WHERE id = 1")
	blocked(done, "UPDATE a")
	// Reads and writes of unlocked tables go on.
	if got := rowsToStr(t, db, writer, "SELECT v FROM a"); got != "0" {
		t.Errorf("read under a READ lock: %s", got)
	}
	mustExec(t, db, writer, "CREATE TABLE c (id INT PRIMARY KEY)")
	mustExec(t, db, writer, "INSERT INTO c VALUES (1)")
	// The lock holder may not write a table it locked READ, but may write
	// one it locked WRITE.
	if _, err := db.Exec(dumper, "INSERT INTO a VALUES (2, 0)"); err == nil || !strings.Contains(err.Error(), "READ lock") {
		t.Errorf("write to an own READ-locked table: %v", err)
	}
	mustExec(t, db, dumper, "INSERT INTO b VALUES (1, 1)")
	mustExec(t, db, dumper, "UNLOCK TABLES")
	finished(done, "UPDATE a")

	// A transaction's COMMIT waits too; BEGIN releases the session's locks.
	// (A transaction belongs to the goroutine that runs it.)
	ready, lockTaken := make(chan error, 1), make(chan struct{})
	done = make(chan error, 1)
	go func() {
		_, err := db.Exec(writer, "BEGIN")
		if err == nil {
			_, err = db.Exec(writer, "UPDATE b SET v = 5 WHERE id = 1")
		}
		ready <- err
		<-lockTaken
		_, err = db.Exec(writer, "COMMIT")
		done <- err
	}()
	if err := <-ready; err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, dumper, "LOCK TABLES b READ")
	close(lockTaken)
	blocked(done, "COMMIT of a write to b")
	mustExec(t, db, dumper, "BEGIN")
	finished(done, "COMMIT")
	mustExec(t, db, dumper, "COMMIT")

	// FLUSH TABLES WITH READ LOCK (mysqldump --lock-all-tables) holds back
	// writes to every table; FLUSH TABLES alone is accepted.
	mustExec(t, db, dumper, "FLUSH /*!40101 LOCAL */ TABLES")
	mustExec(t, db, dumper, "FLUSH TABLES WITH READ LOCK")
	done = write("INSERT INTO c VALUES (2)")
	blocked(done, "INSERT INTO c")
	db.ReleaseSessionLocks(dumpSess) // the connection ends
	finished(done, "INSERT INTO c")

	if got := rowsToStr(t, db, ctx, "SELECT (SELECT v FROM a WHERE id = 1), (SELECT v FROM b), (SELECT COUNT(*) FROM c)"); got != "1|5|2" {
		t.Errorf("final state: %s", got)
	}
}

// A writer gives up after the lock wait timeout or when its context ends.
func TestTableLockWaitEndsWithContext(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE a (id INT PRIMARY KEY)")
	holder := engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, holder, "LOCK TABLES a READ")
	short, cancel := context.WithTimeout(engine.WithSession(ctx, engine.NewSession()), 100*time.Millisecond)
	defer cancel()
	if _, err := db.Exec(short, "INSERT INTO a VALUES (1)"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("write past its deadline: %v", err)
	}
}
