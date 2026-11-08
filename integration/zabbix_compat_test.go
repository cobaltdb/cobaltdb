package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Zabbix 7.0's server ran the database out of memory on its first
// configuration sync (found by running it against cobaltdb-server):
//   - comma joins (`FROM item_parameter p, items i, hosts h WHERE
//     p.itemid = i.itemid AND i.hostid = h.hostid ...`) built the cartesian
//     product before the WHERE filtered it: three tables of 2,000 rows hit
//     the 10,000,000 intermediate-row limit, and Zabbix's tables took the
//     server past 3 GB. WHERE conjuncts now become join conditions
//     (whereConditionsIntoJoins);
//   - DELETE b FROM a, b WHERE ... (a target that is not the first FROM
//     table) was a parse error.
//
// Expected values are MySQL 8.4's.
func TestZabbixStatementShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE hosts (hostid INT PRIMARY KEY, status INT)",
		"CREATE TABLE items (itemid INT PRIMARY KEY, hostid INT, flags INT, KEY items_1 (hostid))",
		"CREATE TABLE item_parameter (item_parameterid INT PRIMARY KEY, itemid INT, name VARCHAR(10), KEY item_parameter_1 (itemid))",
	} {
		mustExec(t, db, ctx, s)
	}
	const n = 2000
	var hv, iv, pv []string
	for k := range n {
		hv = append(hv, fmt.Sprintf("(%d, %d)", k, k%3))
		iv = append(iv, fmt.Sprintf("(%d, %d, %d)", k, k, k%4))
		pv = append(pv, fmt.Sprintf("(%d, %d, 'p%d')", k, k, k))
	}
	mustExec(t, db, ctx, "INSERT INTO hosts VALUES "+strings.Join(hv, ", "))
	mustExec(t, db, ctx, "INSERT INTO items VALUES "+strings.Join(iv, ", "))
	mustExec(t, db, ctx, "INSERT INTO item_parameter VALUES "+strings.Join(pv, ", "))
	start := time.Now()
	got, err := idxDiffRows(db, ctx, "SELECT COUNT(*), MIN(p.itemid), MAX(p.itemid) FROM item_parameter p, items i, hosts h "+
		"WHERE p.itemid = i.itemid AND i.hostid = h.hostid AND h.status IN (0, 1) AND i.flags <> 2", nil)
	if err != nil {
		t.Fatalf("comma join: %v", err)
	}
	// hosts with status 0 or 1: k%3 != 2; items with flags <> 2: k%4 != 2.
	want := 0
	for k := range n {
		if k%3 != 2 && k%4 != 2 {
			want++
		}
	}
	if !strings.HasPrefix(got, fmt.Sprintf("%d ", want)) {
		t.Errorf("comma join = %s, want %d rows", got, want)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("comma join took %v", d)
	}

	for _, s := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY, x INT, s VARCHAR(5))",
		"CREATE TABLE b (id INT PRIMARY KEY, aid INT, y INT)",
		"CREATE TABLE c (id INT PRIMARY KEY, bid INT, z INT)",
		"INSERT INTO a VALUES (1, 10, 'p'), (2, 20, 'q'), (3, NULL, 'r'), (4, 40, NULL)",
		"INSERT INTO b VALUES (1, 1, 5), (2, 1, 6), (3, 2, NULL), (4, 9, 7), (5, NULL, 8)",
		"INSERT INTO c VALUES (1, 1, 100), (2, 3, 200), (3, 4, 300), (4, NULL, 400)",
	} {
		mustExec(t, db, ctx, s)
	}
	for q, want := range map[string]string{
		"SELECT a.id, b.id, c.id FROM a, b, c WHERE a.id = b.aid AND c.bid = b.id ORDER BY 1, 2, 3":                         "1 1 1;2 3 2",
		"SELECT a.id, b.id, c.id FROM a, b LEFT JOIN c ON c.bid = b.id WHERE a.id = b.aid ORDER BY 1, 2, 3":                 "1 1 1;1 2 <nil>;2 3 2",
		"SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON b.aid = a.id, c WHERE c.bid = b.id OR b.id IS NULL ORDER BY 1, 2, 3": "1 1 1;2 3 2;3 <nil> 1;3 <nil> 2;3 <nil> 3;3 <nil> 4;4 <nil> 1;4 <nil> 2;4 <nil> 3;4 <nil> 4",
		"SELECT a.id, b.id FROM a, b WHERE a.id = b.aid OR b.aid IS NULL ORDER BY 1, 2":                                     "1 1;1 2;1 5;2 3;2 5;3 5;4 5",
		"SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b, c WHERE b.aid = a.id AND c.bid = b.id) ORDER BY 1":               "1;2",
		"SELECT x.id, y.id FROM a x, a y WHERE x.x < y.x ORDER BY 1, 2":                                                     "1 2;1 4;2 4",
	} {
		got, err := idxDiffRows(db, ctx, q, nil)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}

	// A DELETE target may be any table of the FROM list.
	for _, s := range []string{
		"DELETE b FROM a, b WHERE a.id = b.aid AND a.id = 2",
		"DELETE y FROM a x, b y WHERE y.aid = x.id AND x.id = 1 AND y.id = 2",
		"DELETE c FROM a JOIN b ON b.aid = a.id JOIN c ON c.bid = b.id WHERE a.id = 1",
	} {
		mustExec(t, db, ctx, s)
	}
	for q, want := range map[string]string{
		"SELECT id FROM a ORDER BY id": "1;2;3;4",
		"SELECT id FROM b ORDER BY id": "1;4;5",
		"SELECT id FROM c ORDER BY id": "2;3;4",
	} {
		if got, err := idxDiffRows(db, ctx, q, nil); err != nil || got != want {
			t.Errorf("after the DELETEs: %s = %q (%v), want %q", q, got, err, want)
		}
	}
}
