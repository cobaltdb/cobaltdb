package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// Stored programs with MySQL's compound statements. Procedure, function
// and trigger bodies refused DECLARE, SELECT ... INTO, WHILE, REPEAT,
// LOOP, CASE, cursors and handlers ("unexpected token: DECLARE"), OUT
// parameters did not reach the @variable given for them, and SELECT ...
// INTO @v failed to parse. Expected values are MySQL 8.4's.
func TestStoredProgramCompoundStatements(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&interpolateParams=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := db.Conn(ctx) // user variables belong to one session
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rowsOf := func(q string) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, q)
		if err != nil {
			return "error: " + err.Error()
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			cells := make([]string, len(vals))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";")
	}
	for _, q := range []string{
		"CREATE TABLE acc (id INT PRIMARY KEY, bal INT)",
		"INSERT INTO acc VALUES (1, 100), (2, 50)",
		"CREATE TABLE items (id INT PRIMARY KEY, price INT, cat VARCHAR(5))",
		"INSERT INTO items VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'a'), (4, 40, 'c')",
		"CREATE TABLE log (msg VARCHAR(50))",
		"CREATE PROCEDURE xfer(IN a INT, IN b INT, IN amt INT) BEGIN DECLARE cur INT; SELECT bal INTO cur FROM acc WHERE id = a; " +
			"IF cur >= amt THEN UPDATE acc SET bal = bal - amt WHERE id = a; UPDATE acc SET bal = bal + amt WHERE id = b; END IF; END",
		"CREATE PROCEDURE getbal(IN a INT, OUT r INT) BEGIN SELECT bal INTO r FROM acc WHERE id = a; END",
		"CREATE PROCEDURE sumcur(OUT total INT) BEGIN DECLARE done INT DEFAULT 0; DECLARE p INT; " +
			"DECLARE c CURSOR FOR SELECT price FROM items ORDER BY id; DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1; " +
			"SET total = 0; OPEN c; rd: LOOP FETCH c INTO p; IF done THEN LEAVE rd; END IF; IF p = 20 THEN ITERATE rd; END IF; " +
			"SET total = total + p; END LOOP; CLOSE c; END",
		"CREATE PROCEDURE safeins(IN i INT) BEGIN DECLARE EXIT HANDLER FOR 1062 BEGIN INSERT INTO log VALUES (CONCAT('dup ', i)); END; " +
			"INSERT INTO items VALUES (i, 0, 'z'); INSERT INTO log VALUES (CONCAT('ok ', i)); END",
		"CREATE PROCEDURE grade(IN i INT, OUT g VARCHAR(10)) BEGIN DECLARE pr INT; SELECT price INTO pr FROM items WHERE id = i; " +
			"CASE WHEN pr IS NULL THEN SET g = 'none'; WHEN pr < 25 THEN SET g = 'cheap'; ELSE SET g = 'dear'; END CASE; END",
		"CREATE PROCEDURE rep(IN n INT) BEGIN DECLARE k INT DEFAULT 0; REPEAT SET k = k + 1; INSERT INTO log VALUES (CONCAT('r', k)); UNTIL k >= n END REPEAT; END",
		"CREATE PROCEDURE nested() BEGIN DECLARE x INT DEFAULT 1; BEGIN DECLARE x INT DEFAULT 2; INSERT INTO log VALUES (CONCAT('inner ', x)); END; " +
			"INSERT INTO log VALUES (CONCAT('outer ', x)); END",
		"CREATE PROCEDURE sig(IN v INT) BEGIN IF v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative'; END IF; END",
		"CREATE FUNCTION catcount(c VARCHAR(5)) RETURNS INT READS SQL DATA BEGIN DECLARE n INT; SELECT COUNT(*) INTO n FROM items WHERE cat = c; RETURN n; END",
		"CREATE FUNCTION fact(n INT) RETURNS BIGINT DETERMINISTIC BEGIN DECLARE r BIGINT DEFAULT 1; DECLARE i INT DEFAULT 2; " +
			"WHILE i <= n DO SET r = r * i; SET i = i + 1; END WHILE; RETURN r; END",
		"CREATE TABLE audit (n INT)",
		"CREATE TRIGGER tq BEFORE INSERT ON acc FOR EACH ROW BEGIN DECLARE m INT DEFAULT 0; SELECT MAX(bal) INTO m FROM acc; " +
			"IF NEW.bal IS NULL THEN SET NEW.bal = m + 1; END IF; INSERT INTO audit VALUES (m); END",
	} {
		exec(q)
	}
	exec("CALL xfer(1, 2, 30)")
	exec("CALL xfer(1, 2, 300)") // refused by the IF
	if got := rowsOf("SELECT id, bal FROM acc ORDER BY id"); got != "1|70;2|80" {
		t.Errorf("after xfer: %s", got)
	}
	exec("CALL getbal(2, @r)")
	exec("CALL sumcur(@t)")
	exec("CALL grade(1, @g1)")
	exec("CALL grade(4, @g2)")
	exec("CALL grade(99, @g3)")
	if got := rowsOf("SELECT @r, @t, @g1, @g2, @g3"); got != "80|80|cheap|dear|none" {
		t.Errorf("OUT parameters: %s", got)
	}
	exec("CALL safeins(5)")
	exec("CALL safeins(5)")
	exec("CALL rep(2)")
	exec("CALL nested()")
	if got := rowsOf("SELECT msg FROM log"); got != "ok 5;dup 5;r1;r2;inner 2;outer 1" {
		t.Errorf("log: %s", got)
	}
	if _, err := c.ExecContext(ctx, "CALL sig(-1)"); err == nil || !strings.Contains(err.Error(), "negative") {
		t.Errorf("SIGNAL: %v", err)
	}
	if got := rowsOf("SELECT catcount('a'), catcount('q'), fact(5), fact(0)"); got != "2|0|120|1" {
		t.Errorf("functions: %s", got)
	}
	exec("INSERT INTO acc (id) VALUES (3)")
	if got := rowsOf("SELECT bal FROM acc WHERE id = 3"); got != "81" {
		t.Errorf("trigger default: %s", got)
	}
	if got := rowsOf("SELECT n FROM audit"); got != "80" {
		t.Errorf("trigger audit: %s", got)
	}
	// SELECT ... INTO @v outside a stored program.
	exec("SELECT price, cat INTO @p, @k FROM items WHERE id = 3")
	exec("SELECT price FROM items WHERE id = 99 INTO @p") // no row: unchanged
	if got := rowsOf("SELECT @p, @k"); got != "30|a" {
		t.Errorf("SELECT INTO: %s", got)
	}
	if _, err := c.ExecContext(ctx, "SELECT price INTO @p FROM items"); err == nil || !strings.Contains(err.Error(), "1172") {
		t.Errorf("SELECT INTO of several rows: %v", err)
	}
}

// Compound procedure and function bodies are kept as written and run the
// same after the database is reopened.
func TestStoredProgramBodiesPersist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sp.db")
	ctx := context.Background()
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE t (n INT)",
		"CREATE PROCEDURE fill(IN k INT) BEGIN DECLARE i INT DEFAULT 0; WHILE i < k DO INSERT INTO t VALUES (i); SET i = i + 1; END WHILE; END",
		"CREATE FUNCTION tri(n INT) RETURNS INT BEGIN DECLARE s INT DEFAULT 0; lp: LOOP IF n <= 0 THEN LEAVE lp; END IF; SET s = s + n; SET n = n - 1; END LOOP; RETURN s; END",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "CALL fill(4)"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*), SUM(n), tri(4) FROM t"); got != "4|6|10" {
		t.Errorf("after reopen: %s", got)
	}
}

// A procedure calling itself (directly or through another) recursed until
// the Go stack overflowed, which killed the server process. MySQL refuses
// recursive calls by default (max_sp_recursion_depth = 0, error 1456).
func TestRecursiveProcedureCallIsRefused(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE hits (n INT)",
		"CREATE PROCEDURE self() BEGIN CALL self(); END",
		"CREATE PROCEDURE pa(IN k INT) BEGIN INSERT INTO hits VALUES (k); CALL pb(k + 1); END",
		"CREATE PROCEDURE pb(IN k INT) BEGIN CALL pa(k + 1); END",
		"CREATE PROCEDURE leaf(IN k INT) BEGIN INSERT INTO hits VALUES (k); END",
		"CREATE PROCEDURE outer2() BEGIN CALL leaf(1); CALL leaf(2); END",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{"CALL self()", "CALL pa(1)"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "Recursive limit 0") {
			t.Errorf("%s: err = %v, want the recursion limit error", q, err)
		}
	}
	// Calling another procedure (twice, not recursively) still works.
	if _, err := db.Exec(ctx, "CALL outer2()"); err != nil {
		t.Fatal(err)
	}
	// pa's INSERT before its failing CALL stays, as in MySQL (each
	// statement of a procedure autocommits): 1 from pa, 1 and 2 from leaf.
	if got := rowsToStr(t, db, ctx, "SELECT n FROM hits ORDER BY n"); got != "1;1;2" {
		t.Errorf("hits = %s", got)
	}
}

// information_schema.PARAMETERS was empty, so tools (DBeaver, Workbench)
// showed routines without parameters. Expected rows are MySQL 8.4's.
func TestInformationSchemaParameters(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE PROCEDURE pr(IN a INT, OUT b VARCHAR(10), INOUT c DECIMAL(8,2), d DATETIME(3)) BEGIN SET b = 'x'; END",
		"CREATE FUNCTION fx(x BIGINT UNSIGNED, y TEXT) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT(x, y)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	want := "fx|0|NULL|NULL|varchar|20|varchar(20)|FUNCTION;" +
		"fx|1|IN|x|bigint|NULL|bigint unsigned|FUNCTION;" +
		"fx|2|IN|y|text|65535|text|FUNCTION;" +
		"pr|1|IN|a|int|NULL|int|PROCEDURE;" +
		"pr|2|OUT|b|varchar|10|varchar(10)|PROCEDURE;" +
		"pr|3|INOUT|c|decimal|NULL|decimal(8,2)|PROCEDURE;" +
		"pr|4|IN|d|datetime|NULL|datetime(3)|PROCEDURE"
	got := rowsToStr(t, db, ctx, "SELECT SPECIFIC_NAME, ORDINAL_POSITION, PARAMETER_MODE, PARAMETER_NAME, DATA_TYPE, "+
		"CHARACTER_MAXIMUM_LENGTH, DTD_IDENTIFIER, ROUTINE_TYPE FROM information_schema.PARAMETERS ORDER BY SPECIFIC_NAME, ORDINAL_POSITION")
	if got != want {
		t.Errorf("PARAMETERS:\n got %s\nwant %s", got, want)
	}
}
