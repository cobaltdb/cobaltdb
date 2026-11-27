package integration

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// XA transactions as MySQL runs them (.NET's TransactionScope sends them
// through MySqlConnector: nopCommerce's installer failed on XA START). A
// branch is ACTIVE until XA END, IDLE until XA PREPARE, which detaches it
// from the session: another session lists it with XA RECOVER and ends it
// with XA COMMIT or XA ROLLBACK. Error codes and states copied from MySQL
// 8.4.
func TestXATransactions(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "xa.db")} {
		t.Run(filepath.Base(path), func(t *testing.T) { runXATransactions(t, path) })
	}
}

func runXATransactions(t *testing.T, path string) {
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s1 := engine.WithSession(context.Background(), engine.NewSession())
	s2 := engine.WithSession(context.Background(), engine.NewSession())
	// Sessions keep their transaction per goroutine, like connections.
	other := func(f func()) {
		done := make(chan struct{})
		go func() { defer close(done); f() }()
		<-done
	}
	code := func(err error) uint16 {
		var xe *engine.XAError
		if errors.As(err, &xe) {
			return xe.Code
		}
		return 0
	}
	expect := func(ctx context.Context, q string, want uint16) {
		t.Helper()
		_, err := db.Exec(ctx, q)
		if got := code(err); got != want || (want == 0 && err != nil) {
			t.Errorf("%s: err %v (code %d), want code %d", q, err, got, want)
		}
	}
	mustExec(t, db, s1, "CREATE TABLE xt (id INT PRIMARY KEY, v INT)")

	expect(s1, "XA START 'g1', 'b1'", 0)
	expect(s1, "INSERT INTO xt VALUES (1, 10)", 0)
	expect(s1, "COMMIT", 1399)
	expect(s1, "BEGIN", 1399)
	expect(s1, "CREATE TABLE xt2 (a INT)", 1399)
	expect(s1, "XA START 'g2'", 1399)
	expect(s1, "XA END 'g2'", 1397)
	expect(s1, "XA END 'g1', 'b1'", 0)
	expect(s1, "INSERT INTO xt VALUES (2, 20)", 1399) // IDLE
	expect(s1, "XA COMMIT 'g1', 'b1'", 1399)          // IDLE needs ONE PHASE or PREPARE
	expect(s1, "XA PREPARE 'g1', 'b1'", 0)
	expect(s1, "XA PREPARE 'g1', 'b1'", 1399) // detached: no branch here
	other(func() {
		if got := rowsToStr(t, db, s2, "SELECT COUNT(*) FROM xt"); got != "0" {
			t.Errorf("prepared row visible: %s", got)
		}
		if got := rowsToStr(t, db, s2, "XA RECOVER"); got != "1|2|2|g1b1" {
			t.Errorf("XA RECOVER = %q", got)
		}
		if got := rowsToStr(t, db, s2, "XA RECOVER CONVERT XID"); got != "1|2|2|0x67316231" {
			t.Errorf("XA RECOVER CONVERT XID = %q", got)
		}
		expect(s2, "XA START 'g1', 'b1'", 1440)
		expect(s2, "XA COMMIT 'g1', 'b1'", 0)
		expect(s2, "XA COMMIT 'g1', 'b1'", 1397)
	})
	if got := rowsToStr(t, db, s1, "SELECT id, v FROM xt"); got != "1|10" {
		t.Errorf("after XA COMMIT: %q", got)
	}

	expect(s1, "XA START 'g3', 'b', 7", 0)
	expect(s1, "INSERT INTO xt VALUES (3, 30)", 0)
	expect(s1, "XA END 'g3', 'b', 7", 0)
	expect(s1, "XA COMMIT 'g3', 'b', 7 ONE PHASE", 0)
	expect(s1, "XA START 'g4'", 0)
	expect(s1, "INSERT INTO xt VALUES (4, 40)", 0)
	expect(s1, "XA END 'g4'", 0)
	expect(s1, "XA ROLLBACK 'g4'", 0)
	expect(s1, "BEGIN", 0)
	expect(s1, "XA START 'g5'", 1400)
	expect(s1, "ROLLBACK", 0)
	expect(s1, "XA START 'g6' JOIN", 1398)
	expect(s1, "XA ROLLBACK 'nope'", 1397)
	if got := rowsToStr(t, db, s1, "SELECT GROUP_CONCAT(id ORDER BY id) FROM xt"); got != "1,3" {
		t.Errorf("rows: %q", got)
	}

	// A prepared branch keeps its row locks and survives its session's
	// statements; XA ROLLBACK from another session undoes it.
	expect(s1, "XA START 'g7'", 0)
	expect(s1, "UPDATE xt SET v = 11 WHERE id = 1", 0)
	expect(s1, "XA END 'g7'", 0)
	expect(s1, "XA PREPARE 'g7'", 0)
	expect(s1, "INSERT INTO xt VALUES (5, 50)", 0) // the session is free again
	other(func() {
		expect(s2, "XA ROLLBACK 'g7'", 0)
	})
	if got := rowsToStr(t, db, s1, "SELECT GROUP_CONCAT(CONCAT(id, ':', v) ORDER BY id) FROM xt"); got != "1:10,3:30,5:50" {
		t.Errorf("after XA ROLLBACK: %q", got)
	}
}
