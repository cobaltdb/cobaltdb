package integration

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// Running mysqldump against the server, and loading its output back, failed
// in several places (found with the MySQL 8.4 client tools):
//   - SHOW CREATE TABLE printed the engine's own dialect (AUTOINCREMENT,
//     REAL for DECIMAL(10,2), no secondary indexes), so a dump lost every
//     index and MySQL could not load it;
//   - SHOW CREATE TABLE of a view, SHOW FIELDS FROM a view, SHOW TRIGGERS,
//     information_schema.FILES and COLUMN_STATISTICS failed;
//   - the mysql client sends the dump's "-- ..." header as a query of its
//     own, which failed with "empty statement";
//   - mysqldump's view and trigger DDL (ALGORITHM=, DEFINER=`u`@`h`, SQL
//     SECURITY, /*!50003 ... */ wrappers, _latin1'x' introducers) did not
//     parse, and stored definitions kept the comment markers;
//   - an unaliased expression's result column was named "expr" or "HEX()"
//     instead of its text, as MySQL names it.
func TestMySQLDumpCompatibility(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	exec := func(stmts ...string) {
		t.Helper()
		for _, s := range stmts {
			if _, err := db.ExecContext(ctx, s); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
	}
	rows := func(q string) string {
		t.Helper()
		r, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		cols, _ := r.Columns()
		out := []string{strings.Join(cols, ",")}
		for r.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			cells := make([]string, len(vals))
			for i, v := range vals {
				cells[i] = v.String
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, "\n")
	}

	exec(
		"-- MySQL dump 10.13  Distrib 8.4.13",
		"/* a comment */",
		"CREATE TABLE p (id INT PRIMARY KEY, name VARCHAR(20) UNIQUE)",
		"CREATE TABLE c (id INT PRIMARY KEY AUTO_INCREMENT, pid INT, amount DECIMAL(10,2) NOT NULL DEFAULT 0, "+
			"n INT UNSIGNED, e ENUM('a','b') DEFAULT 'a', note TEXT, "+
			"CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id) ON DELETE CASCADE, CHECK (amount >= 0))",
		"CREATE INDEX c_pid ON c (pid)",
		"INSERT INTO p VALUES (1, 'a')",
		"INSERT INTO c (pid, amount, n) VALUES (1, 12.5, 3)",
		// mysqldump's view and trigger DDL.
		"/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */ "+
			"/*!50001 VIEW `v` AS select `p`.`id` AS `id`,concat(`p`.`name`,_utf8mb4'!') AS `bang` from `p` */",
		"CREATE TABLE lg (pid INT)",
		"/*!50003 CREATE TRIGGER trg_c AFTER INSERT ON c FOR EACH ROW INSERT INTO lg VALUES (NEW.pid) */",
	)

	wantCreate := "CREATE TABLE `c` (\n" +
		"  `id` int NOT NULL AUTO_INCREMENT,\n" +
		"  `pid` int DEFAULT NULL,\n" +
		"  `amount` decimal(10,2) NOT NULL DEFAULT '0.00',\n" + // MySQL quotes and scales numeric defaults
		"  `n` int unsigned DEFAULT NULL,\n" +
		"  `e` enum('a','b') DEFAULT 'a',\n" +
		"  `note` text,\n" +
		"  PRIMARY KEY (`id`),\n" +
		"  KEY `c_pid` (`pid`),\n" +
		"  CONSTRAINT `fk_p` FOREIGN KEY (`pid`) REFERENCES `p` (`id`) ON DELETE CASCADE,\n" +
		"  CONSTRAINT `c_chk_1` CHECK ((`amount` >= 0))\n" +
		") ENGINE=InnoDB AUTO_INCREMENT=2 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	got := rows("SHOW CREATE TABLE c")
	if got != "Table,Create Table\nc|"+wantCreate {
		t.Errorf("SHOW CREATE TABLE c:\n%s\nwant\n%s", got, wantCreate)
	}
	// The text creates the same table again (indexes included). DROP TABLE
	// drops the table's triggers, as in MySQL; a dump creates them after
	// the table.
	exec("DROP TABLE c", wantCreate, "CREATE TRIGGER trg_c AFTER INSERT ON c FOR EACH ROW INSERT INTO lg VALUES (NEW.pid)")
	if again := rows("SHOW CREATE TABLE c"); again != "Table,Create Table\nc|"+wantCreate {
		t.Errorf("SHOW CREATE TABLE after recreating from its text:\n%s", again)
	}

	for q, want := range map[string]string{
		"SHOW CREATE TABLE v": "View,Create View,character_set_client,collation_connection\nv|CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW `v` AS select `p`.`id` AS `id`,concat(`p`.`name`,_utf8mb4'!') AS `bang` from `p`|utf8mb4|utf8mb4_general_ci",
		"SHOW FIELDS FROM v":  "Field,Type,Null,Key,Default,Extra\nid|int|NO|||\nbang|varchar(21)|YES|||",
		"SELECT * FROM v":     "id,bang\n1|a!",
		"SHOW TRIGGERS LIKE 'c'": "Trigger,Event,Table,Statement,Timing,Created,sql_mode,Definer,character_set_client,collation_connection,Database Collation\n" +
			"trg_c|INSERT|c|INSERT INTO lg VALUES (NEW.pid)|AFTER|TS|ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION|root@localhost|utf8mb4|utf8mb4_general_ci|utf8mb4_0900_ai_ci",
		"SHOW TRIGGERS LIKE 'p'":                                    "Trigger,Event,Table,Statement,Timing,Created,sql_mode,Definer,character_set_client,collation_connection,Database Collation",
		"SHOW CREATE TRIGGER trg_c":                                 "Trigger,sql_mode,SQL Original Statement,character_set_client,collation_connection,Database Collation,Created\ntrg_c|ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION|CREATE DEFINER=`root`@`localhost` TRIGGER `trg_c` AFTER INSERT ON `c` FOR EACH ROW INSERT INTO lg VALUES (NEW.pid)|utf8mb4|utf8mb4_general_ci|utf8mb4_0900_ai_ci|TS",
		"SHOW CREATE DATABASE IF NOT EXISTS shop":                   "Database,Create Database\nshop|CREATE DATABASE /*!32312 IF NOT EXISTS*/ `shop` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */",
		"SELECT COUNT(*) FROM information_schema.FILES":             "COUNT(*)\n0",
		"SELECT COUNT(*) FROM information_schema.COLUMN_STATISTICS": "COUNT(*)\n0",
		"SHOW PROCEDURE STATUS WHERE Db = 'shop'":                   "Db,Name,Type,Language,Definer,Modified,Created,Security_type,Comment,character_set_client,collation_connection,Database Collation",
		"SHOW FUNCTION STATUS":                                      "Db,Name,Type,Language,Definer,Modified,Created,Security_type,Comment,character_set_client,collation_connection,Database Collation",
		"SHOW GRANTS":                                               "Grants for root@%\nGRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION",
		// MySQL writes view joins in parentheses.
		"SELECT `p`.`id` AS `id`,count(`lg`.`pid`) AS `n` from ((`p` left join `lg` on((`lg`.`pid` = `p`.`id`)))) group by `p`.`id`": "id,n\n1|0",
		// Result columns are named after the expression text.
		"SELECT HEX(name), COUNT(*), id+1, 1, 'x', name AS nm, p.id, id   +   2 FROM p GROUP BY id": "HEX(name),COUNT(*),id+1,1,x,nm,id,id   +   2\n61|1|2|1|x|a|1|3",
	} {
		// Creation times are the object's: compared as TS.
		if got := timestampPattern.ReplaceAllString(rows(q), "TS"); got != want {
			t.Errorf("%s:\n got %q\nwant %q", q, got, want)
		}
	}
	if _, err := db.ExecContext(ctx, ";"); err == nil || !strings.Contains(err.Error(), "1065") {
		t.Errorf("empty query: %v, want error 1065", err)
	}
	exec("INSERT INTO c (pid, amount) VALUES (1, 1)")
	if got := rows("SELECT pid FROM lg"); got != "pid\n1" {
		t.Errorf("trigger after reload: %q", got)
	}
}

var timestampPattern = regexp.MustCompile(`\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?`)
