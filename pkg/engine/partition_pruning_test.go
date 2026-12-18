package engine

import (
	"context"
	"strings"
	"testing"
)

func TestMySQLExplainPartitionsPruning(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	sess := NewSession()
	sess.SetMySQLExplain(true)
	mctx := WithSession(ctx, sess)

	if _, err := db.Exec(mctx, `CREATE TABLE orders (
		id INT,
		total INT
	) PARTITION BY RANGE (id) (
		PARTITION p0 VALUES LESS THAN (100),
		PARTITION p1 VALUES LESS THAN (200),
		PARTITION p2 VALUES LESS THAN (300),
		PARTITION p3 VALUES LESS THAN MAXVALUE
	)`); err != nil {
		t.Fatalf("create partitioned table: %v", err)
	}
	if _, err := db.Exec(mctx, `INSERT INTO orders VALUES (10, 1), (20, 2), (110, 3), (120, 4), (130, 5), (250, 6), (500, 7)`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// 1. Pruned to single partition p1 (3 rows)
	rows, err := db.Query(mctx, `EXPLAIN SELECT * FROM orders WHERE id BETWEEN 100 AND 199`)
	if err != nil {
		t.Fatalf("EXPLAIN pruned: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected EXPLAIN row")
	}
	vals := make([]interface{}, 12)
	ptrs := make([]interface{}, 12)
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		t.Fatalf("Scan EXPLAIN: %v", err)
	}
	if gotParts, _ := vals[3].(string); gotParts != "p1" {
		t.Fatalf("EXPLAIN partitions = %v, want %q", vals[3], "p1")
	}
	if gotRows, _ := vals[9].(int64); gotRows != 3 {
		t.Fatalf("EXPLAIN rows for p1 = %v, want 3", vals[9])
	}

	// 2. Unpruned query shows all 4 partitions and all 7 rows
	rows2, err := db.Query(mctx, `EXPLAIN SELECT * FROM orders`)
	if err != nil {
		t.Fatalf("EXPLAIN unpruned: %v", err)
	}
	defer rows2.Close()
	if !rows2.Next() {
		t.Fatal("expected EXPLAIN row 2")
	}
	if err := rows2.Scan(ptrs...); err != nil {
		t.Fatalf("Scan EXPLAIN 2: %v", err)
	}
	if gotParts, _ := vals[3].(string); gotParts != "p0,p1,p2,p3" {
		t.Fatalf("unpruned EXPLAIN partitions = %v, want %q", vals[3], "p0,p1,p2,p3")
	}
	if gotRows, _ := vals[9].(int64); gotRows != 7 {
		t.Fatalf("unpruned EXPLAIN rows = %v, want 7", vals[9])
	}

	// 3. Non-partitioned table still reports NULL partitions
	if _, err := db.Exec(mctx, `CREATE TABLE plain_t (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create plain_t: %v", err)
	}
	rows3, err := db.Query(mctx, `EXPLAIN SELECT * FROM plain_t`)
	if err != nil {
		t.Fatalf("EXPLAIN plain_t: %v", err)
	}
	defer rows3.Close()
	if !rows3.Next() {
		t.Fatal("expected EXPLAIN row 3")
	}
	if err := rows3.Scan(ptrs...); err != nil {
		t.Fatalf("Scan EXPLAIN 3: %v", err)
	}
	if vals[3] != nil {
		t.Fatalf("non-partitioned EXPLAIN partitions = %v, want nil", vals[3])
	}

	// 4. EXPLAIN FORMAT=JSON includes "partitions": ["p1"]
	var jsonPlan string
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=JSON SELECT * FROM orders WHERE id BETWEEN 100 AND 199`).Scan(&jsonPlan); err != nil {
		t.Fatalf("EXPLAIN FORMAT=JSON: %v", err)
	}
	if !strings.Contains(jsonPlan, `"partitions"`) || !strings.Contains(jsonPlan, `"p1"`) {
		t.Fatalf("EXPLAIN FORMAT=JSON missing partitions: %s", jsonPlan)
	}

	// 5. EXPLAIN FORMAT=TREE includes (partitions: p1)
	var treePlan string
	if err := db.QueryRow(mctx, `EXPLAIN FORMAT=TREE SELECT * FROM orders WHERE id BETWEEN 100 AND 199`).Scan(&treePlan); err != nil {
		t.Fatalf("EXPLAIN FORMAT=TREE: %v", err)
	}
	if !strings.Contains(treePlan, "(partitions: p1)") {
		t.Fatalf("EXPLAIN FORMAT=TREE missing partitions: %s", treePlan)
	}

	// 6. Execute pruned SELECT and verify SHOW STATUS LIKE 'Select_partition_prunes'
	var cnt int64
	if err := db.QueryRow(mctx, `SELECT COUNT(*) FROM orders WHERE id BETWEEN 100 AND 199`).Scan(&cnt); err != nil {
		t.Fatalf("pruned SELECT: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("pruned COUNT(*) = %d, want 3", cnt)
	}
	var stName, stVal string
	if err := db.QueryRow(mctx, `SHOW STATUS LIKE 'Select_partition_prunes'`).Scan(&stName, &stVal); err != nil {
		t.Fatalf("SHOW STATUS Select_partition_prunes: %v", err)
	}
	if stName != "Select_partition_prunes" || stVal == "0" {
		t.Fatalf("SHOW STATUS = (%q, %q), want Select_partition_prunes >= 1", stName, stVal)
	}

	// 7. EXPLAIN UPDATE and EXPLAIN DELETE on partitioned table show pruned partitions and rows
	for _, sql := range []string{
		`EXPLAIN UPDATE orders SET total = 999 WHERE id = 120`,
		`EXPLAIN DELETE FROM orders WHERE id BETWEEN 100 AND 199`,
	} {
		er, err := db.Query(mctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if !er.Next() {
			t.Fatalf("%s: expected row", sql)
		}
		if err := er.Scan(ptrs...); err != nil {
			t.Fatalf("%s scan: %v", sql, err)
		}
		er.Close()
		if gotParts, _ := vals[3].(string); gotParts != "p1" {
			t.Fatalf("%s partitions = %v, want p1", sql, vals[3])
		}
		if gotRows, _ := vals[9].(int64); gotRows != 3 {
			t.Fatalf("%s rows = %v, want 3", sql, vals[9])
		}
	}

	// 8. EXPLAIN JOIN against a partitioned table reports its partitions
	jr, err := db.Query(mctx, `EXPLAIN SELECT * FROM plain_t JOIN orders ON plain_t.id = orders.id`)
	if err != nil {
		t.Fatalf("EXPLAIN JOIN partitioned: %v", err)
	}
	defer jr.Close()
	rowIdx := 0
	for jr.Next() {
		if err := jr.Scan(ptrs...); err != nil {
			t.Fatalf("Scan JOIN EXPLAIN row %d: %v", rowIdx, err)
		}
		if rowIdx == 1 {
			if gotParts, _ := vals[3].(string); gotParts != "p0,p1,p2,p3" {
				t.Fatalf("JOIN partitioned table partitions = %v, want p0,p1,p2,p3", vals[3])
			}
		}
		rowIdx++
	}
	if rowIdx != 2 {
		t.Fatalf("expected 2 JOIN EXPLAIN rows, got %d", rowIdx)
	}
}
