package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/go-sql-driver/mysql"
)

// Partition maintenance as MySQL 8.4 answers it: ALTER TABLE ... ANALYZE |
// CHECK | OPTIMIZE | REPAIR PARTITION return the maintenance result set,
// COALESCE PARTITION and ADD PARTITION [PARTITIONS n | (definitions)] of a
// HASH/KEY table move every row to its new partition, and the errors
// (1505, 1507, 1508, 1509, 1514, 1515, 1492, 1735, 1567) are MySQL's.
// partitionTestConn starts a MySQL server over an in-memory engine and
// returns statement helpers for one connection to it.
func partitionTestConn(t *testing.T) (exec func(string), rowsOf func(string) string, fails func(string, int)) {
	t.Helper()
	db, err := engine.Open(":memory:", engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	srv := NewMySQLServer(db, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	c, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/dfz?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetMaxOpenConns(1)
	exec = func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rowsOf = func(q string) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, q)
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
			var parts []string
			for _, v := range vals {
				parts = append(parts, v.String)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return strings.Join(out, ";")
	}
	fails = func(q string, code int) {
		t.Helper()
		_, err := c.ExecContext(ctx, q)
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("Error %d", code)) {
			t.Errorf("%s: %v, want %d", q, err, code)
		}
	}
	return exec, rowsOf, fails
}

func TestMySQLPartitionMaintenance(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)

	exec("CREATE TABLE pr (a INT) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))")
	for q, want := range map[string]string{
		"ALTER TABLE pr ANALYZE PARTITION p0":    "dfz.pr|analyze|status|OK",
		"ALTER TABLE pr CHECK PARTITION ALL":     "dfz.pr|check|status|OK",
		"ALTER TABLE pr REPAIR PARTITION p0, p1": "dfz.pr|repair|status|OK",
		"ALTER TABLE pr OPTIMIZE PARTITION p1":   "dfz.pr|optimize|note|Table does not support optimize on partitions. All partitions will be rebuilt and analyzed.;dfz.pr|optimize|status|OK",
		"ALTER TABLE pr ANALYZE PARTITION px":    "dfz.pr|analyze|Error|Error in list of partitions to dfz.pr;dfz.pr|analyze|status|Operation failed",
		"ALTER TABLE nosuch CHECK PARTITION p0":  "dfz.nosuch|check|Error|Table 'dfz.nosuch' doesn't exist;dfz.nosuch|check|status|Operation failed",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	exec("ALTER TABLE pr REBUILD PARTITION ALL")
	fails("ALTER TABLE pr REBUILD PARTITION px", 1507)
	fails("ALTER TABLE pr COALESCE PARTITION 1", 1509)
	fails("ALTER TABLE pr ADD PARTITION PARTITIONS 1", 1492)
	fails("ALTER TABLE pr DROP PARTITION px, py", 1508) // counted before the names
	fails("ALTER TABLE pr TRUNCATE PARTITION px", 1735)
	fails("ALTER TABLE pr ADD PARTITION (PARTITION `p2 ` VALUES LESS THAN (30))", 1567)
	fails("ALTER TABLE pr ANALYZE PARTITION p0, ADD COLUMN b INT", 1064)
	exec("CREATE TABLE np (a INT)")
	fails("ALTER TABLE np COALESCE PARTITION 1", 1505)
	fails("ALTER TABLE np REBUILD PARTITION p0", 1505)

	exec("CREATE TABLE ph (a INT) PARTITION BY HASH(a) PARTITIONS 4")
	exec("INSERT INTO ph VALUES (1),(2),(3),(4),(5),(6),(7),(8)")
	fails("ALTER TABLE ph COALESCE PARTITION 0", 1515)
	fails("ALTER TABLE ph COALESCE PARTITION 4", 1508)
	fails("ALTER TABLE ph ADD PARTITION PARTITIONS 0", 1514)
	exec("ALTER TABLE ph COALESCE PARTITION 2")
	if got := rowsOf("SELECT a FROM ph PARTITION (p1) ORDER BY a"); got != "1;3;5;7" {
		t.Errorf("after COALESCE, p1 = %q", got)
	}
	exec("ALTER TABLE ph ADD PARTITION PARTITIONS 1")
	if got := rowsOf("SELECT a FROM ph PARTITION (p2) ORDER BY a"); got != "2;5;8" {
		t.Errorf("after ADD PARTITIONS, p2 = %q", got)
	}
	exec("ALTER TABLE ph ADD PARTITION (PARTITION p3)")
	if got := rowsOf("SELECT a FROM ph PARTITION (p3) ORDER BY a"); got != "3;7" {
		t.Errorf("after ADD PARTITION (p3), p3 = %q", got)
	}
	// Pruning finds every row in its new partition.
	for a := 1; a <= 8; a++ {
		if got := rowsOf(fmt.Sprintf("SELECT COUNT(*) FROM ph WHERE a = %d", a)); got != "1" {
			t.Errorf("a = %d: %s rows", a, got)
		}
	}
	if got := rowsOf("SHOW CREATE TABLE ph"); !strings.Contains(got, "PARTITION p3 ENGINE = InnoDB") {
		t.Errorf("SHOW CREATE TABLE ph = %q", got)
	}

	// EXCHANGE PARTITION swaps rows; the table's rows must belong to the
	// partition unless WITHOUT VALIDATION.
	exec("CREATE TABLE ea (a INT PRIMARY KEY, b INT, KEY kb (b)) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))")
	exec("CREATE TABLE eb (A INT PRIMARY KEY, b INT DEFAULT 5 COMMENT 'c', KEY kb2 (b))")
	exec("INSERT INTO ea VALUES (1, 10), (15, 150)")
	exec("INSERT INTO eb VALUES (2, 20), (3, 30)")
	exec("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE eb")
	if got := rowsOf("SELECT a, b FROM ea ORDER BY a"); got != "2|20;3|30;15|150" {
		t.Errorf("ea after EXCHANGE = %q", got)
	}
	if got := rowsOf("SELECT A FROM eb WHERE b = 10"); got != "1" { // through the rebuilt index
		t.Errorf("eb after EXCHANGE = %q", got)
	}
	if got := rowsOf("SELECT a FROM ea WHERE b = 30"); got != "3" {
		t.Errorf("ea index after EXCHANGE = %q", got)
	}
	exec("INSERT INTO eb VALUES (12, 120)")
	fails("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE eb", 1737)
	exec("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE eb WITHOUT VALIDATION")
	if got := rowsOf("SELECT a FROM ea ORDER BY a"); got != "1;12;15" {
		t.Errorf("p0 after EXCHANGE WITHOUT VALIDATION = %q", got)
	}
	exec("CREATE TABLE ec (a INT PRIMARY KEY, b BIGINT, KEY kb (b))")
	fails("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE ec", 1736)
	fails("ALTER TABLE ea EXCHANGE PARTITION px WITH TABLE ec", 1735)
	fails("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE ph", 1732)
	fails("ALTER TABLE np EXCHANGE PARTITION p0 WITH TABLE ec", 1505)
	fails("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE nosuch", 1146)
	exec("CREATE TEMPORARY TABLE et (a INT PRIMARY KEY, b INT, KEY kb (b))")
	fails("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE et", 1733)
	exec("CREATE TABLE er (a INT PRIMARY KEY, b INT, KEY kb (b), FOREIGN KEY (a) REFERENCES eb (A))")
	fails("ALTER TABLE ea EXCHANGE PARTITION p0 WITH TABLE er", 1740)
}

// RANGE/LIST COLUMNS over several columns route rows by the tuple of their
// values (only the first column was read), LINEAR HASH by MySQL's
// powers-of-two rule, and both are shown as MySQL shows them.
func TestMySQLMultiColumnAndLinearPartitioning(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE rc (a INT, b INT) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (1, 10), PARTITION p1 VALUES LESS THAN (1, MAXVALUE), PARTITION p2 VALUES LESS THAN (MAXVALUE, MAXVALUE))")
	exec("INSERT INTO rc VALUES (1, 5), (1, 50), (0, 99), (2, 0)")
	for p, want := range map[string]string{"p0": "0|99;1|5", "p1": "1|50", "p2": "2|0"} {
		if got := rowsOf("SELECT a, b FROM rc PARTITION (" + p + ") ORDER BY a, b"); got != want {
			t.Errorf("rc %s = %q, want %q", p, got, want)
		}
	}
	if got := rowsOf("SHOW CREATE TABLE rc"); !strings.Contains(got, "PARTITION BY RANGE  COLUMNS(a,b)\n(PARTITION p0 VALUES LESS THAN (1,10) ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN (1,MAXVALUE)") {
		t.Errorf("SHOW CREATE TABLE rc = %q", got)
	}
	exec("CREATE TABLE lc (a INT, b CHAR(2)) PARTITION BY LIST COLUMNS (a, b) (PARTITION p0 VALUES IN ((1, 'a'), (2, NULL)), PARTITION p1 VALUES IN ((3, 'c')))")
	exec("INSERT INTO lc VALUES (1, 'a'), (2, NULL), (3, 'c')")
	fails("INSERT INTO lc VALUES (1, 'c')", 1526)
	if got := rowsOf("SELECT a FROM lc PARTITION (p1)"); got != "3" {
		t.Errorf("lc p1 = %q", got)
	}
	if got := rowsOf("SELECT PARTITION_METHOD, PARTITION_EXPRESSION, PARTITION_DESCRIPTION FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'lc' ORDER BY PARTITION_ORDINAL_POSITION"); got != "LIST COLUMNS|`a`,`b`|(1,'a'),(2,NULL);LIST COLUMNS|`a`,`b`|(3,'c')" {
		t.Errorf("lc PARTITIONS = %q", got)
	}
	fails("CREATE TABLE e1 (a INT, b INT) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (1, 10), PARTITION p1 VALUES LESS THAN (1, 10))", 1493)
	fails("CREATE TABLE e2 (a INT, b INT) PARTITION BY LIST COLUMNS (a, b) (PARTITION p0 VALUES IN ((1, 2), (1, 2)))", 1495)
	fails("CREATE TABLE e3 (a INT, b INT) PARTITION BY LIST COLUMNS (a, b) (PARTITION p0 VALUES IN (1, 2))", 1064)
	fails("CREATE TABLE e4 (a INT, b INT) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (1))", 1064)
	fails("CREATE TABLE e5 (a INT, b INT) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (1, 2))", 1657)
	fails("CREATE TABLE e6 (a INT) PARTITION BY HASH(a) PARTITIONS 3 (PARTITION x, PARTITION y)", 1064)
	fails("CREATE TABLE e7 (a INT PRIMARY KEY, b INT) PARTITION BY KEY (a, b) PARTITIONS 2", 1503)

	// MySQL 8.4's LINEAR HASH placement of these values over 6 partitions.
	exec("CREATE TABLE lh (a INT) PARTITION BY LINEAR HASH(a) PARTITIONS 6")
	exec("INSERT INTO lh VALUES (-7),(-1),(0),(1),(2),(3),(4),(5),(6),(7),(8),(13),(NULL)")
	for p, want := range map[string]string{"p0": ";0;8", "p1": "-7;1", "p2": "2;6", "p3": "-1;3;7", "p4": "4", "p5": "5;13"} {
		if got := rowsOf("SELECT a FROM lh PARTITION (" + p + ") ORDER BY a"); got != want {
			t.Errorf("lh %s = %q, want %q", p, got, want)
		}
	}
	if got := rowsOf("SHOW CREATE TABLE lh"); !strings.Contains(got, "PARTITION BY LINEAR HASH (`a`)\nPARTITIONS 6 */") {
		t.Errorf("SHOW CREATE TABLE lh = %q", got)
	}
	exec("CREATE TABLE lk (a INT, b INT, PRIMARY KEY (a, b)) PARTITION BY LINEAR KEY ALGORITHM=1 (a, b) PARTITIONS 3")
	if got := rowsOf("SHOW CREATE TABLE lk"); !strings.Contains(got, "PARTITION BY LINEAR KEY */ /*!50611 ALGORITHM = 1 */ /*!50100 (a,b)\nPARTITIONS 3 */") {
		t.Errorf("SHOW CREATE TABLE lk = %q", got)
	}
	exec("CREATE TABLE hn (a INT) PARTITION BY HASH(a) PARTITIONS 2 (PARTITION x, PARTITION y)")
	if got := rowsOf("SELECT GROUP_CONCAT(PARTITION_NAME ORDER BY PARTITION_ORDINAL_POSITION) FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'hn'"); got != "x,y" {
		t.Errorf("hn partitions = %q", got)
	}
}

// A NULL HASH value is LLONG_MIN, as MySQL's part_val_int gives it (p2 of
// three partitions, not p0), and INSERT/UPDATE IGNORE skip a row no
// partition takes with warning 1526 (1748 outside PARTITION (...)), a
// partitioned table giving the unused AUTO_INCREMENT values back.
func TestMySQLPartitionNullHashAndIgnore(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE hn (a INT, b INT, c VARCHAR(5)) PARTITION BY HASH (a + b) PARTITIONS 3")
	exec("INSERT INTO hn VALUES (26, 25, 'x0'), (8, -4, 'x1'), (NULL, 39, 'x2')")
	if got := rowsOf("SELECT c FROM hn PARTITION (p2)"); got != "x2" {
		t.Errorf("hn p2 = %q, want x2", got)
	}
	exec("CREATE TABLE ig (a INT AUTO_INCREMENT, b INT, PRIMARY KEY (a, b)) PARTITION BY LIST (b) (PARTITION p0 VALUES IN (1), PARTITION p1 VALUES IN (2))")
	exec("INSERT IGNORE INTO ig (b) VALUES (1), (5), (2)")
	if got := rowsOf("SHOW WARNINGS"); got != "Warning|1526|Table has no partition for value 5" {
		t.Errorf("warnings = %q", got)
	}
	exec("INSERT IGNORE INTO ig PARTITION (p0) (b) VALUES (1), (2)")
	if got := rowsOf("SHOW WARNINGS"); got != "Warning|1748|Found a row not matching the given partition set" {
		t.Errorf("warnings = %q", got)
	}
	exec("INSERT IGNORE INTO ig (b) SELECT 7")
	exec("UPDATE IGNORE ig SET b = 9 WHERE b = 1")
	if got := rowsOf("SHOW WARNINGS"); got != "Warning|1526|Table has no partition for value 9;Warning|1526|Table has no partition for value 9" {
		t.Errorf("update warnings = %q", got)
	}
	exec("INSERT INTO ig (b) VALUES (2)")
	if got := rowsOf("SELECT a, b FROM ig ORDER BY a"); got != "1|1;2|2;3|1;4|2" {
		t.Errorf("ig = %q", got)
	}
}

// A keyless row an UPDATE moved to another partition leaves a tombstone
// under its key in the old tree; REMOVE PARTITIONING and REORGANIZE
// PARTITION read the trees in order and wrote the tombstone over the live
// row, losing it.
func TestMySQLPartitionMergeKeepsMovedRows(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE mv (a INT, b INT, c VARCHAR(5)) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (4, 15), PARTITION p1 VALUES LESS THAN (5, 16), PARTITION pm VALUES LESS THAN (MAXVALUE, MAXVALUE))")
	exec("INSERT INTO mv VALUES (7, 3, 'x1'), (0, 2, 'x7'), (4, 20, 'x8')")
	exec("UPDATE mv SET a = NULL WHERE c = 'x1'") // pm -> p0
	exec("ALTER TABLE mv REORGANIZE PARTITION p0, p1 INTO (PARTITION q0 VALUES LESS THAN (4, 0), PARTITION q1 VALUES LESS THAN (5, 16))")
	if got := rowsOf("SELECT GROUP_CONCAT(c ORDER BY c) FROM mv PARTITION (q0)"); got != "x1,x7" {
		t.Errorf("q0 = %q", got)
	}
	exec("UPDATE mv SET a = 9 WHERE c = 'x7'") // q0 -> pm
	exec("ALTER TABLE mv REMOVE PARTITIONING")
	if got := rowsOf("SELECT GROUP_CONCAT(c ORDER BY c) FROM mv"); got != "x1,x7,x8" {
		t.Errorf("after REMOVE PARTITIONING = %q", got)
	}
}

// Column DDL rewrote the table's own tree, which a partitioned table's
// rows are not in: ADD COLUMN ... DEFAULT left them NULL and DROP/MODIFY/
// FIRST read them back shifted. CREATE INDEX and ADD CHECK read the same
// empty tree: the index stayed empty and the check accepted violations.
func TestMySQLPartitionedColumnDDL(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE pq (id INT NOT NULL, a INT, b VARCHAR(5), c INT, PRIMARY KEY (id)) PARTITION BY HASH(id) PARTITIONS 3")
	exec("INSERT INTO pq VALUES (1, 1, 'x', 10), (2, 2, 'y', 20), (3, 3, 'z', 30)")
	exec("ALTER TABLE pq ADD COLUMN d INT DEFAULT 7")
	exec("ALTER TABLE pq DROP COLUMN b")
	exec("ALTER TABLE pq MODIFY a VARCHAR(10)")
	exec("ALTER TABLE pq MODIFY c INT FIRST")
	exec("ALTER TABLE pq ADD COLUMN e INT AS (a + 1) STORED")
	if got := rowsOf("SELECT * FROM pq ORDER BY id"); got != "10|1|1|7|2;20|2|2|7|3;30|3|3|7|4" {
		t.Errorf("rows = %q", got)
	}
	exec("CREATE INDEX ia ON pq (a)")
	if got := rowsOf("SELECT id FROM pq WHERE a = '2'"); got != "2" {
		t.Errorf("indexed lookup = %q", got)
	}
	if got := rowsOf("CHECK TABLE pq"); !strings.HasSuffix(got, "|OK") {
		t.Errorf("CHECK TABLE = %q", got)
	}
	fails("ALTER TABLE pq ADD CONSTRAINT ck CHECK (c < 25)", 3819)
	fails("ALTER TABLE pq DROP COLUMN id", 3855)
	fails("ALTER TABLE pq RENAME COLUMN id TO id2", 3855)
	fails("ALTER TABLE pq CHANGE id id2 INT NOT NULL", 3855)
}

// CREATE TABLE LIKE copies the partitioning and an AUTO_INCREMENT column
// keyed by a secondary index (1075 before); temporary tables take no
// partitioning (1562); partition COMMENT/MAX_ROWS are kept.
func TestMySQLPartitionedCreateLike(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE s1 (a INT, b VARCHAR(5)) PARTITION BY RANGE COLUMNS(a, b) (PARTITION p0 VALUES LESS THAN (5, 'm') COMMENT 'low' MAX_ROWS = 10, PARTITION p1 VALUES LESS THAN (MAXVALUE, MAXVALUE))")
	exec("CREATE TABLE t1 LIKE s1")
	if got := rowsOf("SELECT PARTITION_NAME, PARTITION_COMMENT FROM information_schema.PARTITIONS WHERE TABLE_NAME = 't1' ORDER BY 1"); got != "p0|low;p1|" {
		t.Errorf("t1 partitions = %q", got)
	}
	if got := rowsOf("SHOW CREATE TABLE t1"); !strings.Contains(got, "(PARTITION p0 VALUES LESS THAN (5,'m') MAX_ROWS = 10 COMMENT = 'low' ENGINE = InnoDB,") {
		t.Errorf("SHOW CREATE TABLE t1 = %q", got)
	}
	exec("CREATE TABLE lk1 (id INT NOT NULL, c INT NOT NULL AUTO_INCREMENT, PRIMARY KEY (id), KEY (c))")
	exec("CREATE TABLE lk2 LIKE lk1")
	if got := rowsOf("SHOW CREATE TABLE lk2"); !strings.Contains(got, "KEY `c` (`c`)") {
		t.Errorf("SHOW CREATE TABLE lk2 = %q", got)
	}
	fails("CREATE TEMPORARY TABLE tt LIKE s1", 1562)
	fails("CREATE TEMPORARY TABLE tt (a INT) PARTITION BY HASH(a) PARTITIONS 2", 1562)
}

// A partitioning reads no BLOB/JSON column (1502) and its expression only
// MySQL's operators and functions (1564), no constant, random or
// timezone-dependent value (1486, or 1064 from the grammar) and no
// fraction (1491); partitioned tables take no foreign keys (1506).
func TestMySQLPartitionFunctionRules(t *testing.T) {
	exec, _, fails := partitionTestConn(t)
	cols := "(id INT, d DATE, ts TIMESTAMP NULL, s VARCHAR(5), j JSON)"
	for expr, code := range map[string]int{
		"j": 1502, "LENGTH(s)": 1564, "id / 2": 1564, "id & 3": 1564, "IF(id > 0, 1, 0)": 1564,
		"5": 1486, "UNIX_TIMESTAMP(d)": 1486, "YEAR(ts)": 1486, "DATEDIFF(d, '2000-01-01')": 1486,
		"id * 1.5": 1491, "id + RAND()": 1064, "NOW()": 1064,
	} {
		fails("CREATE TABLE pe "+cols+" PARTITION BY HASH("+expr+") PARTITIONS 2", code)
	}
	for _, expr := range []string{"UNIX_TIMESTAMP(ts)", "ABS(id)", "id DIV 2", "MOD(id, 3)", "YEAR(d)", "TO_DAYS(d)", "-id", "id + 1"} {
		exec("CREATE TABLE pe " + cols + " PARTITION BY HASH(" + expr + ") PARTITIONS 2")
		exec("DROP TABLE pe")
	}
	exec("CREATE TABLE par (id INT PRIMARY KEY)")
	fails("CREATE TABLE ch (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES par (id)) PARTITION BY HASH(id) PARTITIONS 2", 1506)
	exec("CREATE TABLE ch (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES par (id))")
	fails("ALTER TABLE ch PARTITION BY HASH(id) PARTITIONS 2", 1506)
	fails("ALTER TABLE par PARTITION BY HASH(id) PARTITIONS 2", 1506)
	exec("CREATE TABLE pp (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2")
	fails("CREATE TABLE ch2 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES pp (nope))", 1506)
}

// COLUMNS partitioning compares text under the columns' collations.
func TestMySQLPartitionColumnsCollation(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE rc1 (id INT, s VARCHAR(5) COLLATE utf8mb4_0900_ai_ci) PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('m'), PARTITION p1 VALUES LESS THAN (MAXVALUE))")
	exec("INSERT INTO rc1 VALUES (1, 'a'), (2, 'z'), (3, 'M'), (4, NULL), (5, 'L')")
	if got := rowsOf("SELECT id FROM rc1 PARTITION (p0) ORDER BY id"); got != "1;4;5" {
		t.Errorf("rc1 p0 = %q", got)
	}
	if got := rowsOf("SELECT id FROM rc1 WHERE s = 'm'"); got != "3" {
		t.Errorf("rc1 s = 'm' = %q", got)
	}
	exec("CREATE TABLE rc2 (id INT, s VARCHAR(5) COLLATE utf8mb4_0900_ai_ci) PARTITION BY LIST COLUMNS(s) (PARTITION p0 VALUES IN ('a', 'b'), PARTITION p1 VALUES IN ('c', NULL))")
	exec("INSERT INTO rc2 VALUES (1, 'A'), (2, 'C'), (3, 'b')")
	fails("INSERT INTO rc2 VALUES (4, 'D')", 1526)
	if got := rowsOf("SELECT id FROM rc2 PARTITION (p1)"); got != "2" {
		t.Errorf("rc2 p1 = %q", got)
	}
}

// An UPDATE ... PARTITION (...) moving a row out of the named set is 1748
// (it moved it), and UPDATE IGNORE of a keyless partitioned table skips
// the rows no partition takes instead of failing as a whole.
func TestMySQLPartitionUpdateTargets(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE ku (a INT, b INT, c VARCHAR(5)) PARTITION BY LIST (a) (PARTITION p0 VALUES IN (1, 2), PARTITION p1 VALUES IN (3, 4))")
	exec("INSERT INTO ku VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z')")
	exec("UPDATE IGNORE ku SET a = a + 1")
	if got := rowsOf("SELECT a, c FROM ku ORDER BY c"); got != "2|x;3|y;4|z" {
		t.Errorf("ku = %q", got)
	}
	fails("UPDATE ku PARTITION (p0) SET a = 4 WHERE c = 'x'", 1748)
	exec("UPDATE IGNORE ku PARTITION (p0) SET a = 4 WHERE c = 'x'")
	if got := rowsOf("SHOW WARNINGS"); got != "Warning|1748|Found a row not matching the given partition set" {
		t.Errorf("warnings = %q", got)
	}
	exec("UPDATE ku PARTITION (p1) SET a = 4 WHERE c = 'y'")
	if got := rowsOf("SELECT a, c FROM ku ORDER BY c"); got != "2|x;4|y;4|z" {
		t.Errorf("ku = %q", got)
	}
}

// ADD/DROP PRIMARY KEY of a partitioned table rekey the rows in their
// partition trees (1105 before); a key leaving out a partitioning column
// is 1503, and KEY () partitioning needs its key (1488).
func TestMySQLPartitionedPrimaryKeyChange(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE pk1 (id INT NOT NULL, a INT NOT NULL, c VARCHAR(5), PRIMARY KEY (id, a)) PARTITION BY HASH(a) PARTITIONS 3")
	exec("INSERT INTO pk1 VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z'), (1, 2, 'w')")
	exec("UPDATE pk1 SET a = 4 WHERE id = 3")
	exec("ALTER TABLE pk1 DROP PRIMARY KEY")
	if got := rowsOf("SELECT id, c FROM pk1 PARTITION (p2) ORDER BY id"); got != "1|w;2|y" {
		t.Errorf("p2 = %q", got)
	}
	fails("ALTER TABLE pk1 ADD PRIMARY KEY (id)", 1503)
	exec("ALTER TABLE pk1 ADD PRIMARY KEY (a, id)")
	fails("INSERT INTO pk1 VALUES (1, 2, 'dup')", 1062)
	if got := rowsOf("SELECT c FROM pk1 WHERE a = 4 AND id = 3"); got != "z" {
		t.Errorf("lookup = %q", got)
	}
	if got := rowsOf("CHECK TABLE pk1"); !strings.HasSuffix(got, "|OK") {
		t.Errorf("CHECK TABLE = %q", got)
	}
	exec("CREATE TABLE pk2 (id INT NOT NULL PRIMARY KEY, c INT) PARTITION BY KEY() PARTITIONS 2")
	fails("ALTER TABLE pk2 DROP PRIMARY KEY", 1488)
}

// A keyless row an UPDATE moves to another partition takes a new row id,
// as InnoDB inserts it there (it follows the partition's other rows).
// Its old key's tombstone in the first partition hid it from index
// lookups, and a transaction moving it back lost it from COUNT(*).
func TestMySQLPartitionMovedKeylessRows(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE mv (a INT, s VARCHAR(5), KEY ks (s)) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)")
	exec("INSERT INTO mv VALUES (15, 'x'), (5, 'y'), (6, 'z')")
	exec("UPDATE mv SET a = 3 WHERE s = 'x'")
	exec("UPDATE mv SET a = 20 WHERE s = 'y'")
	for q, want := range map[string]string{
		"SELECT a FROM mv WHERE s = 'y'":                "20",
		"SELECT a, s FROM mv":                           "6|z;3|x;20|y",
		"SELECT a, s FROM mv LIMIT 1":                   "6|z",
		"SELECT COUNT(*) FROM mv WHERE s IN ('x', 'y')": "2",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	exec("BEGIN")
	exec("UPDATE mv SET a = 30 WHERE s = 'z'")
	exec("UPDATE mv SET a = 8 WHERE s = 'z'")
	if got := rowsOf("SELECT COUNT(*), SUM(a) FROM mv"); got != "3|31" {
		t.Errorf("in transaction: %q", got)
	}
	exec("COMMIT")
	if got := rowsOf("SELECT a, s FROM mv"); got != "3|x;8|z;20|y" {
		t.Errorf("after commit: %q", got)
	}
	if got := rowsOf("SELECT COUNT(*) FROM mv"); got != "3" {
		t.Errorf("COUNT(*) after commit: %q", got)
	}
	// Grouped reads through the index (each partition's rows by the
	// WHERE's index), committed and with the transaction's writes.
	exec("INSERT INTO mv VALUES (40, 'x'), (2, 'z')")
	if got := rowsOf("SELECT s, COUNT(*), SUM(a) FROM mv WHERE s IN ('x', 'z') GROUP BY s ORDER BY s"); got != "x|2|43;z|2|10" {
		t.Errorf("grouped: %q", got)
	}
	exec("BEGIN")
	exec("UPDATE mv SET a = 50 WHERE a = 2")
	if got := rowsOf("SELECT s, COUNT(*), SUM(a) FROM mv WHERE s = 'z' GROUP BY s"); got != "z|2|58" {
		t.Errorf("grouped in transaction: %q", got)
	}
	exec("ROLLBACK")
	if got := rowsOf("CHECK TABLE mv"); !strings.HasSuffix(got, "|OK") {
		t.Errorf("CHECK TABLE = %q", got)
	}
}

// Lookups through a partitioned table's keys and indexes: ordered walks,
// primary key ranges and joins read only the rows they need (they read
// every partition), and rows come in the order MySQL's lookups through
// its partitions give them: range by range, each partition by partition
// (MySQL 8.4's answers).
func TestMySQLPartitionedLookups(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE po (id INT PRIMARY KEY, a INT, s VARCHAR(10), KEY ka (a), KEY ks (s)) PARTITION BY HASH (id) PARTITIONS 4")
	exec("INSERT INTO po WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 300) SELECT n, n % 7, CONCAT('s', LPAD(n % 50, 3, '0')) FROM r")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM po ORDER BY id DESC LIMIT 5", "300;299;298;297;296"},
		{"SELECT id FROM po WHERE a = 3 ORDER BY id DESC LIMIT 4", "297;290;283;276"},
		{"SELECT id, s FROM po ORDER BY s DESC LIMIT 7", "299|s049;249|s049;199|s049;149|s049;99|s049;49|s049;298|s048"},
		{"SELECT id FROM po WHERE id BETWEEN 10 AND 30", "12;16;20;24;28;13;17;21;25;29;10;14;18;22;26;30;11;15;19;23;27"},
		{"SELECT id FROM po WHERE a IN (3, 4) AND id < 60", "24;52;17;45;10;38;3;31;59;4;32;25;53;18;46;11;39"},
		{"SELECT id FROM po WHERE id IN (13, 14, 15, 16) OR id > 296", "13;14;15;16;300;297;298;299"},
		{"SELECT id FROM po WHERE s = 's010'", "60;160;260;10;110;210"},
		{"SELECT id FROM po WHERE id IN (50, 10, 3, 7)", "3;7;10;50"},
		{"SELECT COUNT(*), SUM(a) FROM po WHERE id > 250", "50|153"},
		{"SELECT x.id, y.s FROM po x JOIN po y ON y.id = x.a WHERE x.id IN (8, 9, 10)", "8|s001;9|s002;10|s003"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
	// With the transaction's writes (read through the partitions too).
	exec("BEGIN")
	exec("DELETE FROM po WHERE id = 300")
	exec("UPDATE po SET a = 99 WHERE id = 2")
	exec("INSERT INTO po VALUES (301, 99, 'x')")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM po WHERE id > 296", "297;301;298;299"},
		{"SELECT x.id, y.a FROM po x JOIN po y ON y.id = x.a WHERE x.id = 9", "9|99"},
		{"SELECT COUNT(*) FROM po WHERE a = 99", "2"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("in transaction: %s = %q, want %q", c.q, got, c.want)
		}
	}
	exec("ROLLBACK")
}
