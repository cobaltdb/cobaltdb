package catalog

import (
	"fmt"
	"testing"
)

func TestPrefixKeyedIndexLookupWithRecheck(t *testing.T) {
	c := newPartitionTestCatalog(t)
	execPartitionSQL(t, c, `CREATE TABLE prefixes (
		id INT PRIMARY KEY,
		s VARCHAR(30) COLLATE utf8mb4_bin
	)`)
	execPartitionSQL(t, c, `CREATE UNIQUE INDEX u ON prefixes (s(3))`)
	execPartitionSQL(t, c, `INSERT INTO prefixes VALUES (1, 'abc-one'), (2, 'xyz-nine'), (3, 'def-four')`)

	assertZeroScan := func(label string, fn func()) {
		t.Helper()
		before, _ := c.ScanCounts()
		fn()
		after, _ := c.ScanCounts()
		if after != before {
			t.Fatalf("%s triggered %d full table scan(s), want 0", label, after-before)
		}
	}

	// 1. Exact equality match uses prefix index with 0 full scans.
	assertZeroScan("equality match", func() {
		rows := queryPartitionSQL(t, c, `SELECT id, s FROM prefixes WHERE s = 'abc-one'`)
		if len(rows) != 1 || rows[0][0] != int64(1) || fmt.Sprint(rows[0][1]) != "abc-one" {
			t.Fatalf("equality match got %v, want [[1 abc-one]]", rows)
		}
	})

	// 2. Same prefix, different suffix: prefix index returns candidate, recheck rejects it!
	assertZeroScan("same-prefix mismatch", func() {
		rows := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s = 'abc-two'`)
		if len(rows) != 0 {
			t.Fatalf("same-prefix mismatch got %v, want empty", rows)
		}
	})

	// 3. Parameterized equality uses prefix index with 0 full scans.
	assertZeroScan("parameterized equality", func() {
		rows := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s = ?`, "xyz-nine")
		if len(rows) != 1 || rows[0][0] != int64(2) {
			t.Fatalf("param equality got %v, want [[2]]", rows)
		}
	})

	// 4. IN (...) list uses prefix index with 0 full scans and rechecks every candidate.
	assertZeroScan("IN list", func() {
		rows := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s IN ('abc-one', 'abc-nope', 'xyz-nine') ORDER BY id`)
		if len(rows) != 2 || rows[0][0] != int64(1) || rows[1][0] != int64(2) {
			t.Fatalf("IN list got %v, want [[1] [2]]", rows)
		}
	})

	// 5. LIKE with literal prefix >= prefixLen (4 >= 3) uses prefix index with 0 full scans.
	assertZeroScan("LIKE long prefix", func() {
		rows := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s LIKE 'abc-%'`)
		if len(rows) != 1 || rows[0][0] != int64(1) {
			t.Fatalf("LIKE 'abc-%%' got %v, want [[1]]", rows)
		}
		// Non-matching suffix after prefix must be rejected by recheck.
		rows2 := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s LIKE 'abc-zzz%'`)
		if len(rows2) != 0 {
			t.Fatalf("LIKE 'abc-zzz%%' got %v, want empty", rows2)
		}
	})

	// 6. Short LIKE prefix (< prefixLen) also uses prefix index range scan with 0 full scans!
	assertZeroScan("LIKE short prefix", func() {
		rowsShort := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s LIKE 'ab%'`)
		if len(rowsShort) != 1 || rowsShort[0][0] != int64(1) {
			t.Fatalf("LIKE 'ab%%' got %v, want [[1]]", rowsShort)
		}
	})

	// 7. Range predicates (>=, <, BETWEEN) use prefix index range scan with 0 full scans + exact recheck!
	assertZeroScan("range BETWEEN", func() {
		rRows := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s BETWEEN 'abc-aaa' AND 'def-zzz' ORDER BY id`)
		if len(rRows) != 2 || rRows[0][0] != int64(1) || rRows[1][0] != int64(3) {
			t.Fatalf("BETWEEN got %v, want [[1] [3]]", rRows)
		}
		// Tight bound inside the same prefix ('abc-one' < 'abc-two') must recheck suffix!
		rTight := queryPartitionSQL(t, c, `SELECT id FROM prefixes WHERE s > 'abc-one' AND s < 'abc-zzz'`)
		if len(rTight) != 0 {
			t.Fatalf("tight same-prefix range got %v, want empty", rTight)
		}
	})
}

func TestNonUniquePrefixIndexLookup(t *testing.T) {
	c := newPartitionTestCatalog(t)
	execPartitionSQL(t, c, `CREATE TABLE notes (
		id INT PRIMARY KEY,
		body TEXT COLLATE utf8mb4_bin
	)`)
	execPartitionSQL(t, c, `CREATE INDEX idx_body ON notes (body(5))`)
	execPartitionSQL(t, c, `INSERT INTO notes VALUES
		(1, 'hello-world-1'),
		(2, 'hello-world-2'),
		(3, 'hello-other-3'),
		(4, 'zebra-tail-4')`)

	// Verify non-unique prefix index recorded PrefixLengths = [5].
	idx := c.indexes["idx_body"]
	if idx == nil || !idx.prefixKeyed() || idx.prefixLength("body") != 5 {
		t.Fatalf("expected non-unique prefix index PrefixLengths=[5], got %+v", idx)
	}

	before, _ := c.ScanCounts()
	// Exact match among multiple rows sharing the same 5-char prefix 'hello'
	rows := queryPartitionSQL(t, c, `SELECT id FROM notes WHERE body = 'hello-world-2'`)
	// Short LIKE 'he%' (2 < 5)
	likeRows := queryPartitionSQL(t, c, `SELECT id FROM notes WHERE body LIKE 'he%' ORDER BY id`)
	// Range query
	rangeRows := queryPartitionSQL(t, c, `SELECT id FROM notes WHERE body >= 'hello-world' ORDER BY id`)
	after, _ := c.ScanCounts()

	if after != before {
		t.Fatalf("non-unique prefix index queries did %d full scans, want 0", after-before)
	}
	if len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("equality got %v, want [[2]]", rows)
	}
	if len(likeRows) != 3 || likeRows[0][0] != int64(1) || likeRows[2][0] != int64(3) {
		t.Fatalf("LIKE 'he%%' got %v, want 3 rows [1,2,3]", likeRows)
	}
	if len(rangeRows) != 3 || rangeRows[0][0] != int64(1) || rangeRows[1][0] != int64(2) || rangeRows[2][0] != int64(4) {
		t.Fatalf("range >= 'hello-world' got %v, want [1,2,4]", rangeRows)
	}
}

func TestPrefixKeyedIndexLookupCollationAndComposite(t *testing.T) {
	c := newPartitionTestCatalog(t)

	// 1. 1-to-1 case-insensitive collation (utf8mb4_general_ci) uses prefix index with 0 full scans.
	execPartitionSQL(t, c, `CREATE TABLE ci_pref (
		id INT PRIMARY KEY,
		s VARCHAR(30) COLLATE utf8mb4_general_ci
	)`)
	execPartitionSQL(t, c, `CREATE UNIQUE INDEX u_ci ON ci_pref (s(3))`)
	execPartitionSQL(t, c, `INSERT INTO ci_pref VALUES (1, 'abc-one'), (2, 'def-two')`)
	before, _ := c.ScanCounts()
	rows := queryPartitionSQL(t, c, `SELECT id FROM ci_pref WHERE s = 'ABC-ONE'`)
	after, _ := c.ScanCounts()
	if after != before {
		t.Fatalf("utf8mb4_general_ci prefix lookup did %d full scans, want 0", after-before)
	}
	if len(rows) != 1 || rows[0][0] != int64(1) {
		t.Fatalf("utf8mb4_general_ci lookup got %v, want [[1]]", rows)
	}

	// 2. Expanding Unicode collation (utf8mb4_unicode_ci) with 'ß' vs 'ss' must NOT miss rows.
	execPartitionSQL(t, c, `CREATE TABLE uni_pref (
		id INT PRIMARY KEY,
		s VARCHAR(30) COLLATE utf8mb4_unicode_ci
	)`)
	execPartitionSQL(t, c, `CREATE UNIQUE INDEX u_uni ON uni_pref (s(1))`)
	execPartitionSQL(t, c, `INSERT INTO uni_pref VALUES (1, 'ß')`)
	uRows := queryPartitionSQL(t, c, `SELECT id FROM uni_pref WHERE s = 'ss'`)
	if len(uRows) != 1 || uRows[0][0] != int64(1) {
		t.Fatalf("utf8mb4_unicode_ci 'ß'='ss' got %v, want [[1]]", uRows)
	}

	// 3. Composite prefix-keyed UNIQUE index (a(3), b(3)).
	execPartitionSQL(t, c, `CREATE TABLE comp_pref (
		id INT PRIMARY KEY,
		a VARCHAR(20) COLLATE utf8mb4_bin,
		b VARCHAR(20) COLLATE utf8mb4_bin
	)`)
	execPartitionSQL(t, c, `CREATE UNIQUE INDEX u_ab ON comp_pref (a(3), b(3))`)
	execPartitionSQL(t, c, `INSERT INTO comp_pref VALUES (1, 'foo-1', 'bar-1'), (2, 'foo-2', 'baz-1')`)
	before, _ = c.ScanCounts()
	cRows := queryPartitionSQL(t, c, `SELECT id FROM comp_pref WHERE a = 'foo-1' AND b = 'bar-1'`)
	cMiss := queryPartitionSQL(t, c, `SELECT id FROM comp_pref WHERE a = 'foo-1' AND b = 'bar-9'`)
	after, _ = c.ScanCounts()
	if after != before {
		t.Fatalf("composite prefix lookup did %d full scans, want 0", after-before)
	}
	if len(cRows) != 1 || cRows[0][0] != int64(1) || len(cMiss) != 0 {
		t.Fatalf("composite prefix lookup = (%v, %v), want ([[1]], [])", cRows, cMiss)
	}
}
