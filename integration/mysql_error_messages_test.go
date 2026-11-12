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

// Common errors reached clients with the right code but the engine's own
// wording ("column not found: nope", "index already exists"), DROP TABLE
// of a referenced table as 1105, and a duplicate on a case-insensitive
// UNIQUE column named the folded index key ('a' for an inserted 'A').
// The expected codes and messages are MySQL 8.4's.
func TestMySQLErrorMessages(t *testing.T) {
	edb, err := engine.Open(t.TempDir()+"/errs.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE par (id INT PRIMARY KEY, code VARCHAR(5) COLLATE utf8mb4_0900_ai_ci NOT NULL UNIQUE)",
		"CREATE TABLE chi (id INT PRIMARY KEY, pid INT, note VARCHAR(3), CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES par(id))",
		"CREATE TABLE t2 (a TINYINT, e ENUM('x','y'))",
		"CREATE INDEX ix_q ON chi (note)",
		"INSERT INTO par VALUES (1, 'A')",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, c := range []struct {
		sql  string
		code uint16
		want string
	}{
		{"INSERT INTO par VALUES (2, 'A')", 1062, "Duplicate entry 'A' for key 'par.code'"},
		{"INSERT INTO par VALUES (3, 'a')", 1062, "Duplicate entry 'a' for key 'par.code'"},
		{"DROP TABLE par", 3730, "Cannot drop table 'par' referenced by a foreign key constraint 'fk_p' on table 'chi'."},
		{"INSERT INTO chi VALUES (1, 1, 'toolong')", 1406, "Data too long for column 'note' at row 1"},
		{"CREATE INDEX ix_q ON chi (pid)", 1061, "Duplicate key name 'ix_q'"},
		{"INSERT INTO t2 VALUES (128, 'x')", 1264, "Out of range value for column 'a' at row 1"},
		{"INSERT INTO t2 VALUES (1, 'z')", 1265, "Data truncated for column 'e' at row 1"},
		{"SELECT nope FROM t2", 1054, "Unknown column 'nope' in 'field list'"},
		{"SELECT * FROM missing_table", 1146, "Table 'shop.missing_table' doesn't exist"},
		{"INSERT INTO t2 (a) VALUES (1, 2)", 1136, "Column count doesn't match value count at row 1"},
		{"INSERT INTO t2 (a) VALUES (1), (1, 2)", 1136, "Column count doesn't match value count at row 2"},
		{"UPDATE (SELECT 1 AS a) AS d SET a = 5", 1288, "The target table d of the UPDATE is not updatable"},
		{"DROP VIEW t2", 1347, "'shop.t2' is not VIEW"},
		{"DROP VIEW nov", 1051, "Unknown table 'shop.nov'"},
		{"CREATE TEMPORARY TABLE tmp1 (a INT)", 0, ""},
		{"CREATE VIEW vt AS SELECT a FROM tmp1", 1352, "View's SELECT refers to a temporary table 'tmp1'"},
		{"CREATE VIEW vt AS SELECT a, e FROM t2", 0, ""},
		{"CREATE INDEX ix_vt ON vt (a)", 1347, "'shop.vt' is not BASE TABLE"},
		{"CREATE VIEW vd (a, a) AS SELECT 1, 2", 1060, "Duplicate column name 'a'"},
		{"CREATE VIEW vi AS SELECT 5 INTO @w", 1350, "View's SELECT contains a 'INTO' clause"},
		{"SELECT 1, 2 UNION SELECT 3", 1222, "The used SELECT statements have a different number of columns"},
		{"ALTER TABLE t2", 0, ""},
		{"INSERT INTO t2 (a, nosuch) VALUES (1, 2)", 1054, "Unknown column 'nosuch' in 'field list'"},
		{"CREATE TABLE t2 (x INT)", 1050, "Table 't2' already exists"},
		{"CREATE TABLE mu (id INT PRIMARY KEY, b INT)", 0, ""},
		{"INSERT INTO mu VALUES (1, 1), (2, -1)", 0, ""},
		{"ALTER TABLE mu MODIFY b INT UNSIGNED", 1264, "Out of range value for column 'b' at row 2"},
		{"START TRANSACTION READ ONLY", 0, ""},
		{"DELETE FROM mu", 1792, "Cannot execute statement in a READ ONLY transaction."},
		{"COMMIT", 0, ""},
		{"ALTER TABLE t2 DROP KEY no_such_key", 1091, "Can't DROP 'no_such_key'; check that column/key exists"},
		{"RENAME TABLE t2 TO ``", 1103, "Incorrect table name ''"},
		{"CREATE TABLE fkp (id INT PRIMARY KEY)", 0, ""},
		{"CREATE TABLE fkc (id INT PRIMARY KEY, p INT, CONSTRAINT fkx FOREIGN KEY (p) REFERENCES fkp (id))", 0, ""},
		{"ALTER TABLE fkc DROP FOREIGN KEY fkx", 0, ""},
		{"ALTER TABLE fkc DROP FOREIGN KEY fkx", 1091, "Can't DROP 'fkx'; check that column/key exists"},
		{"CREATE TABLE fko (id INT PRIMARY KEY, p INT, KEY fky (p))", 0, ""},
		{"ALTER TABLE fkc DROP FOREIGN KEY fky", 1091, "Can't DROP 'fky'; check that column/key exists"},
		{"SELECT * FROM (SELECT 1, 2 UNION SELECT 3) x", 1222, "The used SELECT statements have a different number of columns"},
	} {
		_, err := db.ExecContext(ctx, c.sql)
		if c.code == 0 { // setup
			if err != nil {
				t.Errorf("%s: %v", c.sql, err)
			}
			continue
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			t.Errorf("%s: error %v, want MySQL error %d", c.sql, err, c.code)
			continue
		}
		if me.Number != c.code || me.Message != c.want {
			t.Errorf("%s:\n got %d %q\nwant %d %q", c.sql, me.Number, me.Message, c.code, c.want)
		}
	}
}
