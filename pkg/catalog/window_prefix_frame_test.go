package catalog

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A framed window aggregate summed every row's whole frame, so a running
// total written with an explicit frame (`SUM(x) OVER (ORDER BY id ROWS
// BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`) was O(rows^2): 10.7 s
// over 40,000 rows, while the same total with the default frame took 34
// ms. Frames starting at UNBOUNDED PRECEDING now extend one accumulator
// (evalWindowAggPrefixFrame). Results are MySQL 8.4's.
func TestWindowPrefixFramesAreIncremental(t *testing.T) {
	cat, _ := createCatalogWithTxnManager(t)
	for _, sql := range []string{
		"CREATE TABLE w (id INT PRIMARY KEY, g INT, x INT, k INT, d DECIMAL(6,2))",
		"INSERT INTO w VALUES (1,1,4,1,1.25),(2,2,8,2,2.50),(3,0,1,3,3.75),(4,1,5,4,5.00),(5,2,9,0,6.25),(6,0,2,1,7.50),(7,1,NULL,2,8.75),(8,2,10,3,10.00),(9,0,3,4,11.25),(10,1,7,0,12.50),(11,2,0,1,13.75),(12,0,4,2,15.00),(13,1,8,NULL,16.25),(14,2,NULL,4,17.50),(15,0,5,0,18.75),(16,1,9,1,20.00),(17,2,2,2,21.25),(18,0,6,3,22.50),(19,1,10,4,23.75),(20,2,3,0,25.00),(21,0,NULL,1,26.25),(22,1,0,2,27.50),(23,2,4,3,28.75),(24,0,8,4,30.00),(25,1,1,0,31.25),(26,2,5,NULL,32.50),(27,0,9,2,33.75),(28,1,NULL,3,35.00),(29,2,6,4,36.25),(30,0,10,0,37.50)",
	} {
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, SUM(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
			"1:4 2:12 3:13 4:18 5:27 6:29 7:29 8:39 9:42 10:49 11:49 12:53 13:61 14:61 15:66 16:75 17:77 18:83 19:93 20:96 21:96 22:96 23:100 24:108 25:109 26:114 27:123 28:123 29:129 30:139"},
		{"SELECT id, SUM(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) FROM w ORDER BY id",
			"1:N 2:N 3:4 4:12 5:13 6:18 7:27 8:29 9:29 10:39 11:42 12:49 13:49 14:53 15:61 16:61 17:66 18:75 19:77 20:83 21:93 22:96 23:96 24:96 25:100 26:108 27:109 28:114 29:123 30:123"},
		{"SELECT id, COUNT(x) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) FROM w ORDER BY id",
			"1:2 2:3 3:3 4:3 5:4 6:4 7:4 8:4 9:5 10:5 11:5 12:6 13:6 14:6 15:6 16:7 17:7 18:7 19:8 20:8 21:8 22:8 23:9 24:9 25:8 26:9 27:9 28:8 29:9 30:9"},
		{"SELECT id, MIN(x) OVER (ORDER BY k, id ROWS UNBOUNDED PRECEDING) FROM w ORDER BY id",
			"1:1 2:0 3:0 4:0 5:5 6:1 7:0 8:0 9:0 10:5 11:0 12:0 13:8 14:0 15:5 16:0 17:0 18:0 19:0 20:3 21:0 22:0 23:0 24:0 25:1 26:5 27:0 28:0 29:0 30:1"},
		{"SELECT id, MAX(x) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
			"1:10 2:10 3:10 4:10 5:10 6:10 7:10 8:10 9:10 10:10 11:10 12:10 13:8 14:10 15:10 16:10 17:10 18:10 19:10 20:10 21:10 22:10 23:10 24:10 25:10 26:8 27:10 28:10 29:10 30:10"},
		{"SELECT id, AVG(d) OVER (PARTITION BY g ORDER BY k DESC RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM w ORDER BY id",
			"1:20.000000 2:23.125000 3:20.625000 4:N 5:18.571429 6:19.375000 7:21.250000 8:26.875000 9:N 10:17.321429 11:19.375000 12:16.875000 13:18.125000 14:N 15:18.750000 16:20.000000 17:23.125000 18:20.625000 19:N 20:18.571429 21:19.375000 22:21.250000 23:26.875000 24:N 25:17.321429 26:19.375000 27:16.875000 28:14.375000 29:N 30:18.750000"},
		{"SELECT id, SUM(d) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) FROM w ORDER BY id",
			"1:357.50 2:457.50 3:581.25 4:581.25 5:248.75 6:357.50 7:457.50 8:581.25 9:581.25 10:248.75 11:357.50 12:457.50 13:48.75 14:581.25 15:248.75 16:357.50 17:457.50 18:581.25 19:581.25 20:248.75 21:357.50 22:457.50 23:581.25 24:581.25 25:248.75 26:48.75 27:457.50 28:581.25 29:581.25 30:248.75"},
		{"SELECT id, COUNT(*) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM w ORDER BY id",
			"1:30 2:30 3:30 4:30 5:30 6:30 7:30 8:30 9:30 10:30 11:30 12:30 13:30 14:30 15:30 16:30 17:30 18:30 19:30 20:30 21:30 22:30 23:30 24:30 25:30 26:30 27:30 28:30 29:30 30:30"},
	} {
		parsed, err := query.Parse(c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		_, rows, err := cat.Select(parsed.(*query.SelectStmt), nil)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		want := strings.Fields(c.want)
		if len(rows) != len(want) {
			t.Fatalf("%s: %d rows, want %d", c.sql, len(rows), len(want))
		}
		for i, r := range rows {
			id, exp, _ := strings.Cut(want[i], ":")
			if fmt.Sprint(r[0]) != id {
				t.Errorf("%s: row %d is id %v, want %s", c.sql, i, r[0], id)
				continue
			}
			if exp == "N" {
				if r[1] != nil {
					t.Errorf("%s: id %s: %v, want NULL", c.sql, id, r[1])
				}
				continue
			}
			wf, _ := strconv.ParseFloat(exp, 64)
			got, ok := toFloat64(r[1])
			if !ok || math.Abs(got-wf) > 1e-6 {
				t.Errorf("%s: id %s: %v, want %s", c.sql, id, r[1], exp)
			}
		}
	}

	// A running total over n rows visits each row once, not n^2/2 times.
	var sb strings.Builder
	sb.WriteString("INSERT INTO w (id, g, x) VALUES ")
	for i := 1000; i < 5000; i++ {
		if i > 1000 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, %d, %d)", i, i%3, i%17)
	}
	if _, err := cat.ExecuteQuery(sb.String()); err != nil {
		t.Fatal(err)
	}
	before := cat.windowFrameRows.Load()
	parsed, _ := query.Parse("SELECT id, SUM(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w")
	if _, _, err := cat.Select(parsed.(*query.SelectStmt), nil); err != nil {
		t.Fatal(err)
	}
	if visited := cat.windowFrameRows.Load() - before; visited > 2*4030 {
		t.Errorf("running total over 4,030 rows visited %d frame rows; want one pass", visited)
	}
}
