package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A primary key range or IN list, and an IN list on an index, are range
// reads in MySQL's EXPLAIN (they were index_merge without a key), also
// on a partitioned table, whose lookups name its partitions.
func TestMySQLExplainRangeReads(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := NewSession()
	sess.SetMySQLExplain(true)
	ctx := WithSession(context.Background(), sess)
	for _, q := range []string{
		"CREATE TABLE en (id INT NOT NULL, a INT, PRIMARY KEY (id), KEY ka (a))",
		"CREATE TABLE ep (id INT NOT NULL, a INT, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tbl := range []string{"en", "ep"} {
		var sb strings.Builder
		for i := 1; i <= 100; i++ {
			if i > 1 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d)", i, i%7)
		}
		if _, err := db.Exec(ctx, "INSERT INTO "+tbl+" VALUES "+sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	explain := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, "EXPLAIN "+q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("%s: no row", q)
		}
		vals := make([]interface{}, 12)
		ptrs := make([]interface{}, 12)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%v|%v|%v|%v", vals[3], vals[4], vals[6], vals[9])
	}
	for q, want := range map[string]string{
		"SELECT * FROM en WHERE id < 12":              "<nil>|range|PRIMARY|11",
		"SELECT * FROM en WHERE id IN (1, 25)":        "<nil>|range|PRIMARY|2",
		"SELECT * FROM en WHERE id BETWEEN 3 AND 9":   "<nil>|range|PRIMARY|7",
		"SELECT * FROM en WHERE a IN (1, 2)":          "<nil>|range|ka|30",
		"SELECT * FROM ep WHERE id BETWEEN 10 AND 30": "p0,p1|range|PRIMARY|21",
		"SELECT * FROM ep WHERE id = 7":               "p1|const|PRIMARY|1",
	} {
		if got := explain(q); got != want {
			t.Errorf("EXPLAIN %s = %s, want %s", q, got, want)
		}
	}
}
