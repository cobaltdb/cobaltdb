package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// Matomo 5 installed against cobaltdb-server but its tracking and archived
// reports differed from MySQL 8.4's (found by running the same hits on
// both and comparing every archive):
//   - prepared SHOW ... LIKE ? and SHOW INDEX ... WHERE Key_name = ?
//     failed with "placeholder index out of range" (the installer);
//   - `ORDER BY x DESC LIMIT 1` over an index ending in x returned the
//     oldest of rows tied on x; MySQL's backward index scan returns the
//     newest (Matomo attached a visitor's actions to an older visit);
//   - ORDER BY name in a join where two tables have a name column, with
//     a.name selected, was "ambiguous" (MySQL takes the select item; every
//     action report failed);
//   - UPDATE seq SET value = LAST_INSERT_ID(value + 1) did not set the
//     last insert id (every archive got id 0);
//   - SUM(IFNULL(int, 0)) / 1000 and SUM over a derived COUNT were not
//     typed DECIMAL as in MySQL (PHP read 0 for 0.0000 and ints for
//     numeric strings).
//
// Expected values are MySQL 8.4's.
func TestMatomoStatementShapes(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.4.6-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/matomo?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE lv (idvisit INT AUTO_INCREMENT PRIMARY KEY, idsite INT, config_id INT, t DATETIME, tt INT, KEY k (idsite, config_id, t))",
		"INSERT INTO lv (idsite, config_id, t, tt) VALUES (1, 7, '2026-01-01 10:00:00', 0), (1, 7, '2026-01-01 10:00:01', 0), (1, 7, '2026-01-01 10:00:01', 1500), (1, 8, '2026-01-01 10:00:01', 0)",
		"CREATE TABLE la (idaction INT PRIMARY KEY, name VARCHAR(20))",
		"INSERT INTO la VALUES (1, 'b'), (2, 'a'), (3, 'c')",
		"CREATE TABLE lva (id INT PRIMARY KEY, idaction_name INT, idaction_name_ref INT)",
		"INSERT INTO lva VALUES (1, 1, 3), (2, 2, 3), (3, 2, 1)",
		"CREATE TABLE seq (name VARCHAR(20) PRIMARY KEY, value INT)",
		"INSERT INTO seq VALUES ('archives', 10)",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	rowsOf := func(q string, args ...interface{}) string {
		t.Helper()
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var cells []string
			for _, v := range vals {
				cells = append(cells, v.String)
			}
			out = append(out, strings.Join(cells, " "))
		}
		return strings.Join(out, "|")
	}
	// Prepared SHOW statements (database/sql prepares statements with args).
	if got := rowsOf("SHOW TABLES LIKE ?", "l%"); got != "la|lv|lva" {
		t.Errorf("SHOW TABLES LIKE ?: %q", got)
	}
	if got := rowsOf("SHOW CHARACTER SET WHERE `Charset` = ?", "utf8mb4"); !strings.HasPrefix(got, "utf8mb4 ") {
		t.Errorf("SHOW CHARACTER SET WHERE Charset = ?: %q", got)
	}
	if got := rowsOf("SHOW INDEX FROM lv WHERE Key_name = ?", "k"); strings.Count(got, "|") != 2 {
		t.Errorf("SHOW INDEX FROM lv WHERE Key_name = ?: %q", got)
	}
	for q, want := range map[string]string{
		// The newest of the tied rows (idvisit 3), as a backward index scan
		// returns it; without LIMIT or without such an index, key order.
		"SELECT idvisit FROM lv WHERE idsite = 1 AND config_id = 7 AND t <= '2026-01-02' ORDER BY t DESC LIMIT 1": "3",
		"SELECT idvisit FROM lv WHERE idsite = 1 AND config_id = 7 ORDER BY t ASC LIMIT 2":                        "1|2",
		"SELECT idvisit FROM lv ORDER BY t DESC, idsite DESC":                                                     "2|3|4|1",
		// ORDER BY a name two joined tables have, one of them selected.
		"SELECT a.name, COUNT(*) AS c FROM lva LEFT JOIN la a ON a.idaction = lva.idaction_name LEFT JOIN la r ON r.idaction = lva.idaction_name_ref GROUP BY lva.idaction_name ORDER BY c DESC, name ASC": "a 2|b 1",
		"SELECT SUM(IFNULL(tt, 0)) / 1000 FROM lv":                                          "1.5000",
		"SELECT SUM(c) FROM (SELECT config_id, COUNT(*) AS c FROM lv GROUP BY config_id) d": "4",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT SUM(c) AS s FROM (SELECT COUNT(*) AS c FROM lv) d")
	if err != nil {
		t.Fatal(err)
	}
	if cts, err := rows.ColumnTypes(); err != nil || cts[0].DatabaseTypeName() != "DECIMAL" {
		t.Errorf("SUM over a derived COUNT: type %v (%v), want DECIMAL", cts[0].DatabaseTypeName(), err)
	}
	rows.Close()

	// LAST_INSERT_ID(expr) sets the statement's insert id and the session's.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	res, err := conn.ExecContext(ctx, "UPDATE seq SET value = LAST_INSERT_ID(value + 1) WHERE name = 'archives'")
	if err != nil {
		t.Fatal(err)
	}
	if id, err := res.LastInsertId(); err != nil || id != 11 {
		t.Errorf("insert id of UPDATE ... LAST_INSERT_ID(value + 1) = %d (%v), want 11", id, err)
	}
	var sessionID int64
	if err := conn.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&sessionID); err != nil || sessionID != 11 {
		t.Errorf("LAST_INSERT_ID() after it = %d (%v), want 11", sessionID, err)
	}
}
