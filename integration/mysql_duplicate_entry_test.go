package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// MySQL 8 names the violated key with its table ("for key 'u.email'") and
// joins the parts of a composite value with '-'; clients read the key name
// from the message (Prisma's P2002 target, Rails and Laravel handlers).
// CobaltDB sent the bare key name, '1, 1' for composite keys, and an
// UPDATE that changed the primary key to a taken value read "PRIMARY KEY
// constraint failed: duplicate key '1'". Expected messages are MySQL
// 8.4's.
func TestMySQLDuplicateEntryMessages(t *testing.T) {
	edb, err := engine.Open(t.TempDir()+"/dup.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, email VARCHAR(50) UNIQUE, a INT, b INT, UNIQUE KEY ab (a, b), c INT)",
		"CREATE UNIQUE INDEX ci ON u (c)",
		"INSERT INTO u VALUES (1, 'x', 1, 1, 1)",
		"INSERT INTO u VALUES (2, 'w', 5, 5, 5)",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"INSERT INTO u VALUES (3, 'x', 2, 2, 2)", "Duplicate entry 'x' for key 'u.email'"},
		{"INSERT INTO u VALUES (3, 'y', 1, 1, 3)", "Duplicate entry '1-1' for key 'u.ab'"},
		{"INSERT INTO u VALUES (3, 'z', 3, 3, 1)", "Duplicate entry '1' for key 'u.ci'"},
		{"INSERT INTO u VALUES (1, 'q', 4, 4, 4)", "Duplicate entry '1' for key 'u.PRIMARY'"},
		{"UPDATE u SET email = 'x' WHERE id = 2", "Duplicate entry 'x' for key 'u.email'"},
		{"UPDATE u SET a = 1, b = 1 WHERE id = 2", "Duplicate entry '1-1' for key 'u.ab'"},
		{"UPDATE u SET c = 1 WHERE id = 2", "Duplicate entry '1' for key 'u.ci'"},
		{"UPDATE u SET id = 1 WHERE id = 2", "Duplicate entry '1' for key 'u.PRIMARY'"},
	} {
		for _, inTxn := range []bool{false, true} {
			if inTxn {
				if _, err := db.ExecContext(ctx, "BEGIN"); err != nil {
					t.Fatal(err)
				}
			}
			_, err := db.ExecContext(ctx, c.sql)
			var me *mysql.MySQLError
			if !errors.As(err, &me) || me.Number != 1062 || me.Message != c.want {
				t.Errorf("%s (transaction %v): %v, want 1062 %q", c.sql, inTxn, err, c.want)
			}
			if inTxn {
				if _, err := db.ExecContext(ctx, "ROLLBACK"); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}
