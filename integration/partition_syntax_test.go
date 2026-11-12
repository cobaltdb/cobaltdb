package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLPartitioningForms pins MySQL 8.4's partitioning DDL and row
// routing: RANGE over an expression (YEAR(created)) with LESS THAN
// MAXVALUE (parenthesized or not), LIST ... VALUES IN, LIST COLUMNS, RANGE
// COLUMNS over dates, KEY () and LINEAR HASH all parse (they were parse
// errors); NULL goes to the first RANGE partition; a value no partition
// takes is MySQL's 1526; INSERT ... SELECT routes each row; and the
// routing survives a reopen. CHECK (...) NOT ENFORCED is accepted and not
// checked.
func TestMySQLPartitioningForms(t *testing.T) {
	path := filepath.Join(t.TempDir(), "part.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE ev (id INT NOT NULL, created DATE NOT NULL, PRIMARY KEY (id, created)) PARTITION BY RANGE (YEAR(created)) (PARTITION p2023 VALUES LESS THAN (2024), PARTITION p2024 VALUES LESS THAN (2025), PARTITION pmax VALUES LESS THAN MAXVALUE)",
		"CREATE TABLE l1 (id INT, r INT) PARTITION BY LIST (r) (PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (3, NULL))",
		"CREATE TABLE lc (id INT, c VARCHAR(5)) PARTITION BY LIST COLUMNS (c) (PARTITION x VALUES IN ('tr', 'de'), PARTITION y VALUES IN ('us'))",
		"CREATE TABLE rc (id INT, d DATE) PARTITION BY RANGE COLUMNS (d) (PARTITION p0 VALUES LESS THAN ('2024-01-01') ENGINE = InnoDB, PARTITION p1 VALUES LESS THAN (MAXVALUE))",
		"CREATE TABLE k1 (id INT PRIMARY KEY, v INT) PARTITION BY KEY () PARTITIONS 3",
		"CREATE TABLE h1 (id INT, v INT) PARTITION BY LINEAR HASH (id) PARTITIONS 4",
		"CREATE TABLE r2 (id INT, k INT) PARTITION BY RANGE (k) (PARTITION a VALUES LESS THAN (10), PARTITION b VALUES LESS THAN (20))",
		"CREATE TABLE ck (a INT CHECK (a > 0) NOT ENFORCED, b INT, CONSTRAINT bpos CHECK (b > 0) ENFORCED)",
		"INSERT INTO ev VALUES (1, '2023-05-01'), (2, '2024-02-02'), (3, '2030-01-01')",
		"INSERT INTO l1 VALUES (1, 1), (2, 3), (3, NULL)",
		"INSERT INTO lc VALUES (1, 'tr'), (2, 'us')",
		"INSERT INTO rc VALUES (1, '2023-12-31'), (2, '2024-01-01')",
		"INSERT INTO k1 VALUES (1, 1), (2, 2), (3, 3)",
		"INSERT INTO h1 VALUES (1, 1), (-5, 2)",
		"INSERT INTO r2 VALUES (1, NULL), (2, 15)",
		"INSERT INTO ev SELECT id + 10, created FROM ev",
		"INSERT INTO ck VALUES (-1, 1)",
	} {
		mustExec(t, db, ctx, q)
	}
	if _, err := db.Exec(ctx, "INSERT INTO r2 VALUES (3, 25)"); err == nil || !strings.Contains(err.Error(), "Table has no partition for value 25") {
		t.Fatalf("value past the last RANGE bound: err = %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO l1 VALUES (9, 9)"); err == nil || !strings.Contains(err.Error(), "no partition for value 9") {
		t.Fatalf("value in no LIST partition: err = %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ck VALUES (1, -1)"); err == nil {
		t.Fatal("an ENFORCED check let -1 in")
	}
	check := func(db *engine.DB) {
		t.Helper()
		cases := []struct{ q, want string }{
			{"SELECT COUNT(*) FROM ev", "6"},
			{"SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'ev' ORDER BY PARTITION_ORDINAL_POSITION", "p2023|2;p2024|2;pmax|2"},
			{"SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'rc' ORDER BY PARTITION_ORDINAL_POSITION", "p0|1;p1|1"},
			{"SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'l1' ORDER BY PARTITION_ORDINAL_POSITION", "a|1;b|2"},
			{"SELECT COUNT(*) FROM k1", "3"},
			{"SELECT id FROM r2 ORDER BY id", "1;2"},
		}
		for _, c := range cases {
			if got := rowsToStr(t, db, ctx, c.q); got != c.want {
				t.Errorf("%s = %s, want %s", c.q, got, c.want)
			}
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "INSERT INTO ev VALUES (30, '2024-07-07')")
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'ev' AND PARTITION_NAME = 'p2024'"); got != "3" {
		t.Errorf("after reopen, p2024 rows = %s, want 3", got)
	}
}

// TestPartitionMaintenance pins MySQL 8.4's ALTER TABLE ... ADD PARTITION,
// DROP PARTITION (rows of the partition go with it) and TRUNCATE PARTITION
// (they were parse errors): a UNIQUE value freed by a dropped or truncated
// partition can be inserted again (the index entries are rebuilt), MySQL's
// errors for a duplicate partition name, a non-increasing RANGE bound and
// dropping every partition, and the changes survive a reopen.
func TestPartitionMaintenance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pm.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE hist (id INT NOT NULL, clock INT NOT NULL, v INT, PRIMARY KEY (id, clock), UNIQUE KEY uv (v)) PARTITION BY RANGE (clock) (PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (200))",
		"INSERT INTO hist VALUES (1, 50, 1), (2, 150, 2)",
		"ALTER TABLE hist ADD PARTITION (PARTITION p3 VALUES LESS THAN (300))",
		"INSERT INTO hist VALUES (3, 250, 3)",
		"ALTER TABLE hist DROP PARTITION p1",
		"INSERT INTO hist VALUES (4, 150, 1)", // v = 1 is free again
		"ALTER TABLE hist TRUNCATE PARTITION p3",
		"INSERT INTO hist VALUES (5, 260, 3)",
	} {
		mustExec(t, db, ctx, q)
	}
	for q, want := range map[string]string{
		"ALTER TABLE hist ADD PARTITION (PARTITION p2 VALUES LESS THAN (400))": "Duplicate partition name p2",
		"ALTER TABLE hist ADD PARTITION (PARTITION p9 VALUES LESS THAN (250))": "strictly increasing",
		"ALTER TABLE hist DROP PARTITION p2, p3":                               "Cannot remove all partitions",
		"ALTER TABLE hist DROP PARTITION nosuch":                               "Error in list of partitions to DROP",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", q, err, want)
		}
	}
	const rows = "2|150|2;4|150|1;5|260|3"
	if got := rowsToStr(t, db, ctx, "SELECT * FROM hist ORDER BY id"); got != rows {
		t.Fatalf("rows = %s, want %s", got, rows)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, "SELECT * FROM hist ORDER BY id"); got != rows {
		t.Fatalf("after reopen rows = %s, want %s", got, rows)
	}
	if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(PARTITION_NAME ORDER BY PARTITION_ORDINAL_POSITION) FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'hist'"); got != "p2,p3" {
		t.Fatalf("partitions after reopen = %s", got)
	}
	// Values below a dropped first partition's bound go to the new first
	// partition, as in MySQL.
	mustExec(t, db, ctx, "INSERT INTO hist VALUES (6, 10, 9)")
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_ROWS FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'hist' AND PARTITION_NAME = 'p2'"); got != "3" {
		t.Fatalf("p2 rows = %s, want 3", got)
	}
}

// TestShowCreateTablePartitioning pins MySQL 8.4's SHOW CREATE TABLE
// partitioning clause (it was left out, so dumps lost the partitioning),
// and the text loads back to the same partitioning.
func TestShowCreateTablePartitioning(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct{ create, clause string }{
		{"CREATE TABLE sp (id INT NOT NULL, created DATE NOT NULL, PRIMARY KEY (id, created)) PARTITION BY RANGE (YEAR(created)) (PARTITION p2023 VALUES LESS THAN (2024), PARTITION pmax VALUES LESS THAN MAXVALUE)",
			"\n/*!50100 PARTITION BY RANGE (year(`created`))\n(PARTITION p2023 VALUES LESS THAN (2024) ENGINE = InnoDB,\n PARTITION pmax VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */"},
		{"CREATE TABLE ln (r INT) PARTITION BY LIST (r) (PARTITION a VALUES IN (1, NULL))",
			"\n/*!50100 PARTITION BY LIST (`r`)\n(PARTITION a VALUES IN (NULL,1) ENGINE = InnoDB) */"},
		{"CREATE TABLE rcx (id INT, d DATE) PARTITION BY RANGE COLUMNS (d) (PARTITION p0 VALUES LESS THAN ('2024-01-01'), PARTITION p1 VALUES LESS THAN (MAXVALUE))",
			"\n/*!50500 PARTITION BY RANGE  COLUMNS(d)\n(PARTITION p0 VALUES LESS THAN ('2024-01-01') ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN (MAXVALUE) ENGINE = InnoDB) */"},
		{"CREATE TABLE kx (id INT PRIMARY KEY) PARTITION BY KEY () PARTITIONS 2",
			"\n/*!50100 PARTITION BY KEY ()\nPARTITIONS 2 */"},
	}
	for _, c := range cases {
		mustExec(t, db, ctx, c.create)
		name := strings.Fields(c.create)[2]
		show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+name)
		if !strings.HasSuffix(show, c.clause) {
			t.Errorf("SHOW CREATE TABLE %s = %q, want the clause %q", name, show, c.clause)
			continue
		}
		// The text loads back.
		text := strings.SplitN(show, "|", 2)[1]
		mustExec(t, db, ctx, "DROP TABLE "+name)
		mustExec(t, db, ctx, text)
		if again := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+name); again != show {
			t.Errorf("reloaded %s: %q, want %q", name, again, show)
		}
	}
}

// TestReorganizePartition pins MySQL 8.4's REORGANIZE PARTITION: splitting
// a MAXVALUE partition (how a RANGE table with one gains partitions; ADD
// PARTITION is refused there) and merging partitions move the rows into
// the new partitions, and the result survives a reopen.
func TestReorganizePartition(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reorg.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE hist (id INT NOT NULL, clock INT NOT NULL, v INT, PRIMARY KEY (id, clock)) PARTITION BY RANGE (clock) (PARTITION p1 VALUES LESS THAN (100), PARTITION pmax VALUES LESS THAN MAXVALUE)")
	mustExec(t, db, ctx, "INSERT INTO hist VALUES (1, 50, 1), (2, 150, 2), (3, 250, 3), (4, 999, 4)")
	if _, err := db.Exec(ctx, "ALTER TABLE hist ADD PARTITION (PARTITION p3 VALUES LESS THAN (300))"); err == nil || !strings.Contains(err.Error(), "MAXVALUE can only be used in last partition") {
		t.Fatalf("ADD PARTITION after MAXVALUE: err = %v", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE hist REORGANIZE PARTITION pmax INTO (PARTITION p2 VALUES LESS THAN (200), PARTITION p3 VALUES LESS THAN (300), PARTITION pmax VALUES LESS THAN MAXVALUE)")
	parts := "SELECT GROUP_CONCAT(CONCAT(PARTITION_NAME, ':', TABLE_ROWS) ORDER BY PARTITION_ORDINAL_POSITION) FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'hist'"
	if got := rowsToStr(t, db, ctx, parts); got != "p1:1,p2:1,p3:1,pmax:1" {
		t.Fatalf("after the split: %s", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE hist REORGANIZE PARTITION p2, p3 INTO (PARTITION p23 VALUES LESS THAN (300))")
	mustExec(t, db, ctx, "INSERT INTO hist VALUES (5, 120, 5)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, parts); got != "p1:1,p23:3,pmax:1" {
		t.Fatalf("after the merge and a reopen: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM hist"); got != "1,2,3,4,5" {
		t.Fatalf("rows = %s", got)
	}
}

// TestUpdateMovesRowsBetweenPartitions pins MySQL 8.4: an UPDATE that
// changes a row's partition value moves the row to its new partition, so
// dropping or truncating the old partition keeps it (the row stayed in
// the old tree and went with it), on disk and in-memory databases, and
// ROLLBACK puts it back.
func TestUpdateMovesRowsBetweenPartitions(t *testing.T) {
	for _, onDisk := range []bool{true, false} {
		var db *engine.DB
		if onDisk {
			db = openDiskDB(t, "mv.db")
		} else {
			db, _ = p2db(t)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE mv (id INT NOT NULL, clock INT NOT NULL, v INT, PRIMARY KEY (id, clock)) PARTITION BY RANGE (clock) (PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (200))")
		mustExec(t, db, ctx, "INSERT INTO mv VALUES (1, 50, 1), (2, 150, 2), (3, 60, 3)")
		mustExec(t, db, ctx, "UPDATE mv SET clock = 160 WHERE id = 1")
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "UPDATE mv SET clock = 170 WHERE id = 3"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, ctx, "ALTER TABLE mv DROP PARTITION p1")
		if got := rowsToStr(t, db, ctx, "SELECT id, clock FROM mv ORDER BY id"); got != "1|160;2|150" {
			t.Errorf("onDisk=%v: rows = %s, want 1|160;2|150", onDisk, got)
		}
		mustExec(t, db, ctx, "CREATE TABLE kl (id INT, k INT) PARTITION BY LIST (k) (PARTITION a VALUES IN (1), PARTITION b VALUES IN (2))")
		mustExec(t, db, ctx, "INSERT INTO kl VALUES (1, 1), (2, 2)")
		mustExec(t, db, ctx, "UPDATE kl SET k = 2 WHERE id = 1")
		mustExec(t, db, ctx, "ALTER TABLE kl TRUNCATE PARTITION a")
		if got := rowsToStr(t, db, ctx, "SELECT id, k FROM kl ORDER BY id"); got != "1|2;2|2" {
			t.Errorf("onDisk=%v: keyless rows = %s", onDisk, got)
		}
		if _, err := db.Exec(ctx, "UPDATE kl SET k = 9 WHERE id = 2"); err == nil || !strings.Contains(err.Error(), "no partition for value 9") {
			t.Errorf("onDisk=%v: UPDATE to a value no partition takes: %v", onDisk, err)
		}
		if !onDisk {
			_ = db.Close()
		}
	}
}
