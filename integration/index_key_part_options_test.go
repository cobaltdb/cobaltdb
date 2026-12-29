package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Index key part options (a prefix length, DESC) were parsed and dropped,
// so SHOW CREATE TABLE and dumps wrote `c` for `c`(5): MySQL refuses a
// TEXT key part without a length, so such a dump did not load there.
// Keys were listed by name rather than in MySQL's order, and SHOW CREATE
// TABLE left out AUTO_INCREMENT=n, so a dump restarted the counter.
// Expected text is MySQL 8.4's.
func TestIndexKeyPartOptionsAndKeyOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	ctx := context.Background()
	db, err := engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, a INT, b INT NOT NULL, c TEXT, " +
			"KEY zk (a), UNIQUE KEY u_null (a), UNIQUE KEY u_nn (b), KEY ak (c(5)), FULLTEXT KEY ft (c))",
		"CREATE INDEX bb ON t (b DESC)",
		"CREATE UNIQUE INDEX u2 ON t (b, a)",
		"ALTER TABLE t ADD INDEX ac (a ASC, c(10) DESC)",
		"INSERT INTO t (a, b, c) VALUES (1, 1, 'x'), (2, 2, 'y')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	db.Close()
	db, err = engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var name, ddl string
	if err := db.QueryRow(ctx, "SHOW CREATE TABLE t").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	want := "CREATE TABLE `t` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `a` int DEFAULT NULL,\n  `b` int NOT NULL,\n  `c` text,\n" +
		"  PRIMARY KEY (`id`),\n  UNIQUE KEY `u_nn` (`b`),\n  UNIQUE KEY `u_null` (`a`),\n  UNIQUE KEY `u2` (`b`,`a`),\n" +
		"  KEY `zk` (`a`),\n  KEY `ak` (`c`(5)),\n  KEY `bb` (`b` DESC),\n  KEY `ac` (`a`,`c`(10) DESC),\n" +
		"  FULLTEXT KEY `ft` (`c`)\n) ENGINE=InnoDB AUTO_INCREMENT=3 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	if ddl != want {
		t.Errorf("SHOW CREATE TABLE:\n%s\nwant:\n%s", ddl, want)
	}

	rows, err := db.Query(ctx, "SHOW INDEX FROM t")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		vals := make([]interface{}, 15)
		ptrs := make([]interface{}, 15)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(vals[2], " ", vals[4], " ", vals[5], " ", vals[7], " ", vals[10]))
	}
	rows.Close()
	wantIdx := "PRIMARY id A <nil> BTREE|u_nn b A <nil> BTREE|u_null a A <nil> BTREE|u2 b A <nil> BTREE|u2 a A <nil> BTREE|" +
		"zk a A <nil> BTREE|ak c A 5 BTREE|bb b D <nil> BTREE|ac a A <nil> BTREE|ac c D 10 BTREE|ft c <nil> <nil> FULLTEXT"
	if strings.Join(got, "|") != wantIdx {
		t.Errorf("SHOW INDEX:\n%s\nwant:\n%s", strings.Join(got, "|"), wantIdx)
	}

	// The prefix and DESC are display options: the whole value is indexed.
	var n int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE c = 'y' AND b = 2").Scan(&n); err != nil || n != 1 {
		t.Errorf("indexed lookup: %d, %v", n, err)
	}
}
