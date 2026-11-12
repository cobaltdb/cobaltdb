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
