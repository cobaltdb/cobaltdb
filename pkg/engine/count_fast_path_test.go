package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

// COUNT(*), MIN/MAX and integer SUM/AVG read the table without sorting it
// (ForEachLocked, ScanUnordered) and read liveness from the row bytes
// (rowLiveFast): deleted rows (tombstones on a disk database) must not
// count, whatever the rows' text holds.
func TestAggregateFastPathsOnDiskTable(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "agg.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER, r REAL, s TEXT, j JSON)"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := db.Exec(ctx, `INSERT INTO a VALUES (?, ?, ?, 'x"deleted_at":7}}', '{"deleted_at":3}')`, i, i%10, float64(i)/4); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "DELETE FROM a WHERE id > 150 OR id <= 20"); err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		sql  string
		want string
	}{
		{"SELECT COUNT(*) FROM a", "130"},
		{"SELECT COUNT(*) FROM a WHERE v = 3", "13"},
		{"SELECT COUNT(s) FROM a", "130"},
		{"SELECT MIN(id), MAX(id) FROM a", "21 150"},
		{"SELECT MAX(id) FROM a", "150"},
		{"SELECT MIN(v), MAX(v), COUNT(*) FROM a", "0 9 130"},
		{"SELECT SUM(id), AVG(id) FROM a", "11115 85.5"},
		{"SELECT SUM(r) FROM a", "2778.75"},
	}
	for _, c := range checks {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		cols := rows.Columns()
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if !rows.Next() {
			t.Fatalf("%s: no row", c.sql)
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		got := ""
		for i, v := range vals {
			if i > 0 {
				got += " "
			}
			got += formatTestValue(v)
		}
		if got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}

func formatTestValue(v interface{}) string {
	if v == nil {
		return "NULL"
	}
	return fmt.Sprint(v)
}
