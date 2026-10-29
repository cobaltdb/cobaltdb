package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// MySQL trigger bodies use SET NEW.col = expr, IF ... END IF and SIGNAL;
// none of them parsed, so such triggers (and mysqldump imports carrying
// them) failed. BEFORE INSERT triggers also ran after the row was checked
// and encoded, so they could not change what was stored.
func TestMySQLTriggerBodies(t *testing.T) {
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "trg.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, ctx, `CREATE TABLE acct (id INTEGER PRIMARY KEY, email TEXT NOT NULL, bal INTEGER NOT NULL,
				tier TEXT, twice INTEGER AS (bal * 2), CHECK (bal >= 0))`)
			mustExec(t, db, ctx, `CREATE TABLE audit (msg TEXT)`)
			mustExec(t, db, ctx, `CREATE TRIGGER acct_bi BEFORE INSERT ON acct FOR EACH ROW BEGIN
				SET NEW.email = LOWER(TRIM(NEW.email));
				IF NEW.bal IS NULL THEN
					SET NEW.bal = 0;
				ELSEIF NEW.bal > 1000 THEN
					SET NEW.tier = 'gold', NEW.bal = NEW.bal + 1;
				ELSE
					SET NEW.tier = 'basic';
				END IF;
				IF NEW.email NOT LIKE '%@%' THEN
					SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'invalid email';
				END IF;
				INSERT INTO audit VALUES (CONCAT('new ', NEW.email));
			END`)
			mustExec(t, db, ctx, `CREATE TRIGGER acct_bu BEFORE UPDATE ON acct FOR EACH ROW
				IF NEW.bal < OLD.bal - 100 THEN
					SIGNAL SQLSTATE '45001' SET MESSAGE_TEXT = 'withdrawal limit', MYSQL_ERRNO = 3100;
				ELSEIF NEW.bal <> OLD.bal THEN
					SET NEW.tier = CASE WHEN NEW.bal > 1000 THEN 'gold' ELSE 'basic' END;
				END IF`)

			// NOT NULL bal is filled by the trigger before the row is checked.
			mustExec(t, db, ctx, `INSERT INTO acct (id, email, bal) VALUES (1, '  Ali@Example.COM ', NULL)`)
			mustExec(t, db, ctx, `INSERT INTO acct (id, email, bal) VALUES (2, 'b@x.org', 5000)`)
			_, err = db.Exec(ctx, `INSERT INTO acct (id, email, bal) VALUES (3, 'nope', 1)`)
			var sig *catalog.SignalError
			if !errors.As(err, &sig) || sig.SQLState != "45000" || sig.Message != "invalid email" {
				t.Fatalf("SIGNAL: %v", err)
			}
			if got := rowsToStr(t, db, ctx, `SELECT * FROM acct ORDER BY id`); got != "1|ali@example.com|0|NULL|0;2|b@x.org|5001|gold|10002" {
				t.Errorf("after inserts: %s", got)
			}
			if got := rowsToStr(t, db, ctx, `SELECT msg FROM audit ORDER BY msg`); got != "new ali@example.com;new b@x.org" {
				t.Errorf("audit: %s (the failed insert must leave no row)", got)
			}

			mustExec(t, db, ctx, `UPDATE acct SET bal = 900 WHERE id = 1`)
			if _, err := db.Exec(ctx, `UPDATE acct SET bal = 10 WHERE id = 2`); !errors.As(err, &sig) || sig.Errno != 3100 {
				t.Errorf("BEFORE UPDATE SIGNAL: %v", err)
			}
			mustExec(t, db, ctx, `UPDATE acct SET bal = 4950 WHERE id = 2`)
			if got := rowsToStr(t, db, ctx, `SELECT id, bal, tier, twice FROM acct ORDER BY id`); got != "1|900|basic|1800;2|4950|gold|9900" {
				t.Errorf("after updates: %s", got)
			}
			// A value SET NEW gives is checked like any other.
			mustExec(t, db, ctx, `CREATE TRIGGER acct_neg BEFORE UPDATE ON acct FOR EACH ROW SET NEW.bal = -1`)
			if _, err := db.Exec(ctx, `UPDATE acct SET tier = 'x' WHERE id = 1`); err == nil || !strings.Contains(err.Error(), "CHECK") {
				t.Errorf("SET NEW violating CHECK: %v", err)
			}

			for _, bad := range []struct{ sql, want string }{
				{`CREATE TRIGGER t1 AFTER INSERT ON acct FOR EACH ROW SET NEW.bal = 1`, "not allowed in after trigger"},
				{`CREATE TRIGGER t2 BEFORE DELETE ON acct FOR EACH ROW SET NEW.bal = 1`, "no NEW row"},
				{`CREATE TRIGGER t3 BEFORE INSERT ON acct FOR EACH ROW IF 1 THEN SET NEW.bal = 1`, "END IF"},
			} {
				if _, err := db.Exec(ctx, bad.sql); err == nil || !strings.Contains(err.Error(), bad.want) {
					t.Errorf("%s: %v, want %q", bad.sql, err, bad.want)
				}
			}
		})
	}
}

// Over the MySQL protocol a SIGNAL is the client's error: its code, SQLSTATE
// and message text, and a multi-statement query keeps a BEGIN ... END body
// together.
func TestMySQLTriggerSignalOverProtocol(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s&multiStatements=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, `CREATE TABLE t (id INT PRIMARY KEY, v INT);
		CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW BEGIN
			IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'v must not be negative'; END IF;
			SET NEW.v = NEW.v * 10;
		END;
		INSERT INTO t VALUES (1, 2)`); err != nil {
		t.Fatal(err)
	}
	var v int
	if err := db.QueryRowContext(ctx, "SELECT v FROM t WHERE id = 1").Scan(&v); err != nil || v != 20 {
		t.Fatalf("v = %d, %v", v, err)
	}
	_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (2, -1)")
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1644 || string(me.SQLState[:]) != "45000" || me.Message != "v must not be negative" {
		t.Fatalf("SIGNAL over the protocol: %#v", err)
	}
}
