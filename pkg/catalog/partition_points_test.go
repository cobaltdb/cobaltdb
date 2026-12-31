package catalog

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// Pruning by points (catalog_partition_points.go) routes each value a
// WHERE leaves the partitioning column the way INSERT routes a row.
func TestPartitionPruningByPoints(t *testing.T) {
	c := newPartitionTestCatalog(t)
	for _, s := range []string{
		"CREATE TABLE lm (id INT, d DATE) PARTITION BY LIST (MONTH(d)) (PARTITION q0 VALUES IN (NULL), PARTITION q1 VALUES IN (1,2,3), PARTITION q2 VALUES IN (4,5,6), PARTITION q3 VALUES IN (7,8,9), PARTITION q4 VALUES IN (10,11,12))",
		"CREATE TABLE hy (id INT, d DATE) PARTITION BY HASH (YEAR(d)) PARTITIONS 4",
		"CREATE TABLE rdiv (id INT, v INT) PARTITION BY RANGE (id DIV 10) (PARTITION p0 VALUES LESS THAN (1), PARTITION p1 VALUES LESS THAN (2), PARTITION p2 VALUES LESS THAN MAXVALUE)",
		"CREATE TABLE h (id INT, v INT) PARTITION BY HASH (id) PARTITIONS 4",
		"CREATE TABLE lh (id INT, dt DATETIME) PARTITION BY LIST (HOUR(dt)) (PARTITION am VALUES IN (0,1,2,3,4,5,6,7,8,9,10,11), PARTITION pm VALUES IN (12,13,14,15,16,17,18,19,20,21,22,23))",
		"CREATE TABLE hu (id INT, ts TIMESTAMP) PARTITION BY HASH (UNIX_TIMESTAMP(ts)) PARTITIONS 3",
		"CREATE TABLE h2 (a INT, b INT) PARTITION BY HASH (a + b) PARTITIONS 3",
		"CREATE TABLE hs (id INT, s VARCHAR(10)) PARTITION BY KEY (s) PARTITIONS 3",
		"CREATE TABLE ryd (id INT, d DATETIME) PARTITION BY RANGE (YEAR(d)) (PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN (2021), PARTITION p2 VALUES LESS THAN MAXVALUE)",
		"CREATE TABLE rdd (id INT, d DATE) PARTITION BY RANGE (TO_DAYS(d)) (PARTITION p0 VALUES LESS THAN (737791), PARTITION p1 VALUES LESS THAN (738157), PARTITION p2 VALUES LESS THAN MAXVALUE)",
		"CREATE TABLE rc2 (a INT, b INT) PARTITION BY RANGE COLUMNS (a, b) (PARTITION p0 VALUES LESS THAN (10, 0), PARTITION p1 VALUES LESS THAN (10, 50), PARTITION p2 VALUES LESS THAN (20, 0), PARTITION p3 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
		"CREATE TABLE rcs (s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, n INT) PARTITION BY RANGE COLUMNS (s, n) (PARTITION p0 VALUES LESS THAN ('g', 0), PARTITION p1 VALUES LESS THAN ('m', MAXVALUE), PARTITION p2 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
		"CREATE TABLE lc2 (s VARCHAR(5) COLLATE utf8mb4_0900_ai_ci, n INT) PARTITION BY LIST COLUMNS (s, n) (PARTITION p0 VALUES IN (('a', 1), ('b', 2)), PARTITION p1 VALUES IN (('a', 2), ('c', 1)), PARTITION p2 VALUES IN ((NULL, 1), ('b', NULL)))",
		"CREATE TABLE lcc (s CHAR(5), n INT) PARTITION BY LIST COLUMNS (s, n) (PARTITION p0 VALUES IN (('a', 1)), PARTITION p1 VALUES IN (('b', 1)))",
		"CREATE TABLE kc2 (a INT, b INT) PARTITION BY KEY (a, b) PARTITIONS 4",
		"CREATE TABLE kpk (a INT, b INT, PRIMARY KEY (a, b)) PARTITION BY KEY () PARTITIONS 4",
		"CREATE TABLE kcs (s VARCHAR(5), n INT) PARTITION BY KEY (s, n) PARTITIONS 4",
	} {
		execPartitionSQL(t, c, s)
	}
	for _, tc := range []struct {
		sql  string
		args []interface{}
		want []string
	}{
		{"SELECT * FROM lm WHERE d = '2020-05-05'", nil, []string{"q2"}},
		{"SELECT * FROM lm WHERE d = '2020-5-5'", nil, []string{"q2"}},
		{"SELECT * FROM lm WHERE d IN ('2020-01-31', '2021-12-01')", nil, []string{"q1", "q4"}},
		{"SELECT * FROM lm WHERE d IS NULL", nil, []string{"q0"}},
		{"SELECT * FROM lm WHERE d <=> NULL OR d = '2020-08-01'", nil, []string{"q0", "q3"}},
		{"SELECT * FROM lm WHERE d = NULL", nil, []string{}},
		{"SELECT * FROM lm WHERE d IN (NULL)", nil, []string{}},
		{"SELECT * FROM lm WHERE d = ?", []interface{}{"2020-11-11"}, []string{"q4"}},
		{"SELECT * FROM lm WHERE d > '2020-05-05'", nil, []string{"q0", "q1", "q2", "q3", "q4"}},
		{"SELECT * FROM lm WHERE id = 3 AND d = '2020-02-02'", nil, []string{"q1"}},
		{"SELECT * FROM lm WHERE id = 3 OR d = '2020-02-02'", nil, []string{"q0", "q1", "q2", "q3", "q4"}},
		{"SELECT * FROM hy WHERE d = '2021-06-06'", nil, []string{"p1"}},
		{"SELECT * FROM rdiv WHERE id = 15", nil, []string{"p1"}},
		{"SELECT * FROM rdiv WHERE id BETWEEN 8 AND 12", nil, []string{"p0", "p1"}},
		{"SELECT * FROM rdiv WHERE id > 7 AND id < 10", nil, []string{"p0"}},
		{"SELECT * FROM rdiv WHERE id IN (1, 2) AND id >= 2", nil, []string{"p0"}},
		{"SELECT * FROM rdiv WHERE id = '25'", nil, []string{"p2"}},
		{"SELECT * FROM rdiv WHERE id = 2.5", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM rdiv WHERE id < 10", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM h WHERE id BETWEEN 4 AND 5", nil, []string{"p0", "p1"}},
		{"SELECT * FROM h WHERE id >= 1 AND id <= 2 OR id = 7", nil, []string{"p1", "p2", "p3"}},
		{"SELECT * FROM h WHERE id BETWEEN 0 AND 100", nil, []string{"p0", "p1", "p2", "p3"}},
		{"SELECT * FROM h WHERE id BETWEEN 9223372036854775806 AND 9223372036854775807", nil, []string{"p2", "p3"}},
		{"SELECT * FROM lh WHERE dt = '2020-05-05 13:00:00'", nil, []string{"pm"}},
		{"SELECT * FROM lh WHERE dt = '2020-05-05'", nil, []string{"am"}},
		// UNIX_TIMESTAMP reads the session's time zone; a + b reads two
		// columns; KEY over text compares under collations.
		{"SELECT * FROM hu WHERE ts = '2020-05-05 13:00:00'", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM h2 WHERE a = 1 AND b = 2", nil, []string{"p0", "p1", "p2"}},
		// col < the first instant of a value of YEAR/TO_DAYS stays below it.
		{"SELECT * FROM ryd WHERE d >= '2020-01-01' AND d < '2021-01-01'", nil, []string{"p1"}},
		{"SELECT * FROM ryd WHERE d < '2021-01-01 00:00:00.000'", nil, []string{"p0", "p1"}},
		{"SELECT * FROM ryd WHERE d < '2021-01-01 00:00:01'", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM ryd WHERE d < '2021-01-02'", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM ryd WHERE d < '2020-12-31 23:59:59.7'", nil, []string{"p0", "p1"}},
		{"SELECT * FROM ryd WHERE d <= '2021-01-01'", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM rdd WHERE d < '2021-01-01'", nil, []string{"p0", "p1"}},
		{"SELECT * FROM rdd WHERE d < '2021-01-02'", nil, []string{"p0", "p1"}},
		{"SELECT * FROM rdd WHERE d < '2021-01-02 00:00:01'", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM rc2 WHERE a = 15", nil, []string{"p2"}},
		{"SELECT * FROM rc2 WHERE a = 10", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM rc2 WHERE a < 10", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM rc2 WHERE a > 25", nil, []string{"p3"}},
		{"SELECT * FROM rc2 WHERE a BETWEEN 11 AND 19 OR a IS NULL", nil, []string{"p0", "p2"}},
		{"SELECT * FROM rc2 WHERE a IN (1, 30) AND b = 4", nil, []string{"p0", "p3"}},
		{"SELECT * FROM rc2 WHERE b = 4", nil, []string{"p0", "p1", "p2", "p3"}},
		{"SELECT * FROM rcs WHERE s = 'K'", nil, []string{"p1"}},
		{"SELECT * FROM rcs WHERE s >= 'n'", nil, []string{"p2"}},
		{"SELECT * FROM rcs WHERE s = 5", nil, []string{"p0", "p1", "p2"}},
		// LIST COLUMNS and KEY over several columns route the tuples of
		// the points each column is left.
		{"SELECT * FROM lc2 WHERE s = 'A' AND n = 2", nil, []string{"p1"}},
		{"SELECT * FROM lc2 WHERE s IN ('a', 'c') AND n = 1", nil, []string{"p0", "p1"}},
		{"SELECT * FROM lc2 WHERE (s, n) IN (('b', 2), ('c', 1))", nil, []string{"p0", "p1"}},
		{"SELECT * FROM lc2 WHERE s IS NULL AND n = ?", []interface{}{int64(1)}, []string{"p2"}},
		{"SELECT * FROM lc2 WHERE s = 'z' AND n = 1", nil, []string{}},
		{"SELECT * FROM lc2 WHERE s = 'a' AND n = NULL", nil, []string{}},
		{"SELECT * FROM lc2 WHERE s = 'a' AND n > 0", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM lc2 WHERE s = 'a' AND n BETWEEN 1 AND 2", nil, []string{"p0", "p1"}},
		{"SELECT * FROM lc2 WHERE s = 'a'", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM lc2 WHERE s = 1 AND n = 1", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM lc2 WHERE s = 'a' OR n = 1", nil, []string{"p0", "p1", "p2"}},
		{"SELECT * FROM lcc WHERE s = 'a' AND n = 1", nil, []string{"p0", "p1"}},
		{"SELECT * FROM kcs WHERE s = 'a' AND n = 1", nil, []string{"p0", "p1", "p2", "p3"}},
	} {
		assertPrunedParts(t, c, tc.sql, tc.args, tc.want)
	}
	// KEY: the partition a row of the tuple is stored in.
	for _, tc := range []struct {
		table, where string
		tuples       [][]interface{}
	}{
		{"kc2", "a = 1 AND b = 2", [][]interface{}{{int64(1), int64(2)}}},
		{"kc2", "a = 7 AND b IN (3, 4)", [][]interface{}{{int64(7), int64(3)}, {int64(7), int64(4)}}},
		{"kpk", "a = 5 AND b = 9", [][]interface{}{{int64(5), int64(9)}}},
	} {
		tbl := c.tables[tc.table]
		var want []string
		for i, p := range tbl.Partition.Partitions {
			for _, tuple := range tc.tuples {
				name, err := tbl.routePartitionValue(tuple)
				if err != nil {
					t.Fatal(err)
				}
				if name == tc.table+":"+p.Name && (len(want) == 0 || want[len(want)-1] != p.Name) {
					want = append(want, tbl.Partition.Partitions[i].Name)
				}
			}
		}
		assertPrunedParts(t, c, "SELECT * FROM "+tc.table+" WHERE "+tc.where, nil, want)
	}
}

// Every pruned read returns what the same read of an unpartitioned copy
// of the table returns.
func TestPartitionPointsMatchUnpartitioned(t *testing.T) {
	c := newPartitionTestCatalog(t)
	cols := "(id INT, d DATE, dt DATETIME, v INT, s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci)"
	shapes := map[string]string{
		"lm":  "PARTITION BY LIST (MONTH(d)) (PARTITION q0 VALUES IN (NULL), PARTITION q1 VALUES IN (1,2,3), PARTITION q2 VALUES IN (4,5,6), PARTITION q3 VALUES IN (7,8,9), PARTITION q4 VALUES IN (10,11,12))",
		"hy":  "PARTITION BY HASH (YEAR(d)) PARTITIONS 5",
		"rdv": "PARTITION BY RANGE (id DIV 10) (PARTITION p0 VALUES LESS THAN (1), PARTITION p1 VALUES LESS THAN (3), PARTITION p2 VALUES LESS THAN MAXVALUE)",
		"hid": "PARTITION BY HASH (id) PARTITIONS 4",
		"lhi": "PARTITION BY LINEAR HASH (id) PARTITIONS 3",
		"kid": "PARTITION BY KEY (id) PARTITIONS 3",
		"hmd": "PARTITION BY HASH (MOD(id, 7) + 1) PARTITIONS 4",
		"lhr": "PARTITION BY LIST (HOUR(dt)) (PARTITION q0 VALUES IN (NULL, 0, 1, 2, 3, 4, 5), PARTITION q1 VALUES IN (6, 7, 8, 9, 10, 11), PARTITION q2 VALUES IN (12, 13, 14, 15, 16, 17), PARTITION q3 VALUES IN (18, 19, 20, 21, 22, 23))",
		"ryr": "PARTITION BY RANGE (YEAR(d)) (PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN (2021), PARTITION p2 VALUES LESS THAN (2022), PARTITION p3 VALUES LESS THAN MAXVALUE)",
		"rtd": "PARTITION BY RANGE (TO_DAYS(d)) (PARTITION p0 VALUES LESS THAN (737791), PARTITION p1 VALUES LESS THAN (738156), PARTITION p2 VALUES LESS THAN MAXVALUE)",
		"rcc": "PARTITION BY RANGE COLUMNS (id, d) (PARTITION p0 VALUES LESS THAN (5, '2020-01-01'), PARTITION p1 VALUES LESS THAN (5, '2021-06-01'), PARTITION p2 VALUES LESS THAN (20, MAXVALUE), PARTITION p3 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
		"rcs": "PARTITION BY RANGE COLUMNS (s, id) (PARTITION p0 VALUES LESS THAN ('g', 0), PARTITION p1 VALUES LESS THAN ('m', MAXVALUE), PARTITION p2 VALUES LESS THAN ('m ', 5), PARTITION p3 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
		"lid": "PARTITION BY LIST (id) (PARTITION a VALUES IN (NULL, -3, -2, -1, 0, 1, 2, 3, 4, 5), PARTITION b VALUES IN (6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20), PARTITION c VALUES IN (21, 22, 23, 24, 25, 26, 27, 28, 29, 30))",
	}
	// LIST COLUMNS (s, id) lists one spelling of each value s holds under
	// its collation ('é' routes as 'e', 'g' as 'G') with every id.
	var tuples [3][]string
	for i, sv := range []string{"NULL", "'a'", "'B'", "'f'", "'G'", "'h'", "'M'", "'m '", "'n'", "'Z'", "'e'"} {
		for id := -4; id <= 30; id++ {
			iv := fmt.Sprint(id)
			if id == -4 {
				iv = "NULL"
			}
			tuples[(i+id+8)%3] = append(tuples[(i+id+8)%3], "("+sv+", "+iv+")")
		}
	}
	shapes["lcs"] = fmt.Sprintf("PARTITION BY LIST COLUMNS (s, id) (PARTITION p0 VALUES IN (%s), PARTITION p1 VALUES IN (%s), PARTITION p2 VALUES IN (%s))",
		strings.Join(tuples[0], ", "), strings.Join(tuples[1], ", "), strings.Join(tuples[2], ", "))
	shapes["kcd"] = "PARTITION BY KEY (id, d) PARTITIONS 4"
	rng := rand.New(rand.NewSource(7))
	var rows []string
	date := func() string {
		if rng.Intn(10) == 0 {
			return "NULL"
		}
		return fmt.Sprintf("'%d-%02d-%02d'", 2019+rng.Intn(4), 1+rng.Intn(12), 1+rng.Intn(28))
	}
	strVal := func() string {
		words := []string{"a", "B", "f", "G", "g", "h", "M", "m", "m ", "n", "Z", "é", "e"}
		return words[rng.Intn(len(words))]
	}
	for i := 0; i < 400; i++ {
		id := "NULL"
		if rng.Intn(12) != 0 {
			id = fmt.Sprint(rng.Intn(34) - 3)
		}
		dt := "NULL"
		switch rng.Intn(10) {
		case 0:
		case 1, 2: // midnight: dt = '2020-03-01' finds it
			dt = fmt.Sprintf("'2020-03-%02d 00:00:00'", 1+rng.Intn(3))
		default:
			dt = fmt.Sprintf("'2020-03-%02d %02d:%02d:00'", 1+rng.Intn(3), rng.Intn(24), rng.Intn(60))
		}
		str := "NULL"
		if rng.Intn(10) != 0 {
			str = fmt.Sprintf("'%s'", strVal())
		}
		rows = append(rows, fmt.Sprintf("(%s, %s, %s, %d, %s)", id, date(), dt, i, str))
	}
	execPartitionSQL(t, c, "CREATE TABLE u "+cols)
	execPartitionSQL(t, c, "INSERT INTO u VALUES "+strings.Join(rows, ", "))
	names := make([]string, 0, len(shapes))
	for name, spec := range shapes {
		names = append(names, name)
		execPartitionSQL(t, c, "CREATE TABLE "+name+" "+cols+" "+spec)
		execPartitionSQL(t, c, "INSERT INTO "+name+" VALUES "+strings.Join(rows, ", "))
	}
	sort.Strings(names)

	intVal := func() string {
		switch rng.Intn(6) {
		case 0:
			return "NULL"
		case 1:
			return fmt.Sprintf("'%d'", rng.Intn(36)-4)
		case 2:
			return fmt.Sprintf("%d.5", rng.Intn(30))
		}
		return fmt.Sprint(rng.Intn(36) - 4)
	}
	dateVal := func() string {
		switch rng.Intn(6) {
		case 0:
			return "NULL"
		case 1:
			return fmt.Sprintf("'%d-%d-%d'", 2019+rng.Intn(4), 1+rng.Intn(12), 1+rng.Intn(28))
		case 2:
			return fmt.Sprintf("'%d-%02d-%02d 00:00:00'", 2019+rng.Intn(4), 1+rng.Intn(12), 1+rng.Intn(28))
		}
		return date()
	}
	dtVal := func() string {
		switch rng.Intn(5) {
		case 0:
			return "NULL"
		case 1:
			return fmt.Sprintf("'2020-03-%02d'", 1+rng.Intn(3))
		}
		return fmt.Sprintf("'2020-03-%02d %02d:%02d:00'", 1+rng.Intn(3), rng.Intn(24), rng.Intn(60))
	}
	var pred func(depth int) string
	pred = func(depth int) string {
		if depth > 0 && rng.Intn(3) == 0 {
			op := " AND "
			if rng.Intn(2) == 0 {
				op = " OR "
			}
			return "(" + pred(depth-1) + op + pred(depth-1) + ")"
		}
		switch rng.Intn(25) {
		case 22:
			return "(s = '" + strVal() + "' AND id = " + intVal() + ")"
		case 23:
			return "(s IN ('" + strVal() + "', '" + strVal() + "') AND id BETWEEN " + fmt.Sprint(rng.Intn(30)) + " AND " + fmt.Sprint(rng.Intn(34)) + ")"
		case 24:
			return fmt.Sprintf("(id, d) IN ((%s, %s), (%s, %s))", intVal(), dateVal(), intVal(), dateVal())
		case 20:
			bound := []string{"'%d-01-01'", "'%d-01-01 00:00:00'", "'%d-01-02'", "'%d-12-31 23:59:59'", "'%d-01-01 00:00:00.5'", "'%d-06-15'"}[rng.Intn(6)]
			return "d " + []string{"<", "<=", ">", ">="}[rng.Intn(4)] + " " + fmt.Sprintf(bound, 2019+rng.Intn(4))
		case 21:
			lo := 2019 + rng.Intn(3)
			return fmt.Sprintf("(d >= '%d-01-01' AND d < '%d-01-01')", lo, lo+1+rng.Intn(2))
		case 16:
			return "s = '" + strVal() + "'"
		case 17:
			return "s " + []string{"<", "<=", ">", ">="}[rng.Intn(4)] + " '" + strVal() + "'"
		case 18:
			return "s IN ('" + strVal() + "', '" + strVal() + "')"
		case 19:
			return "s IS NULL"
		case 13:
			lo := rng.Intn(36) - 4
			ops := []string{">", ">="}
			ops2 := []string{"<", "<="}
			return fmt.Sprintf("(id %s %d AND id %s %d)", ops[rng.Intn(2)], lo, ops2[rng.Intn(2)], lo+rng.Intn(6))
		case 14:
			lo := rng.Intn(36) - 4
			return fmt.Sprintf("(id IN (%d, %d, %d) AND id %s %d)", lo, lo+1, lo+2, []string{">", ">=", "<", "<="}[rng.Intn(4)], lo+1)
		case 15:
			return "dt = " + fmt.Sprintf("'2020-03-%02d'", 1+rng.Intn(3))
		case 0:
			return "id = " + intVal()
		case 1:
			return "id IN (" + intVal() + ", " + intVal() + ", " + intVal() + ")"
		case 2:
			lo := rng.Intn(36) - 4
			return fmt.Sprintf("id BETWEEN %d AND %d", lo, lo+rng.Intn(40))
		case 3:
			ops := []string{"<", "<=", ">", ">="}
			return "id " + ops[rng.Intn(4)] + " " + intVal()
		case 4:
			return "id IS NULL"
		case 5:
			return "id <=> " + intVal()
		case 6:
			return "d = " + dateVal()
		case 7:
			return "d IN (" + dateVal() + ", " + dateVal() + ")"
		case 8:
			return "d IS NULL"
		case 9:
			return "d <=> " + dateVal()
		case 10:
			return "dt = " + dtVal()
		case 11:
			return "dt IN (" + dtVal() + ", " + dtVal() + ")"
		default:
			return "v < 200"
		}
	}
	read := func(sql string) string {
		got := queryPartitionSQL(t, c, sql)
		lines := make([]string, len(got))
		for i, r := range got {
			lines[i] = fmt.Sprint(r)
		}
		sort.Strings(lines)
		return strings.Join(lines, "\n")
	}
	before := c.PartitionPrunes()
	for i := 0; i < 600; i++ {
		where := pred(2)
		want := read("SELECT id, d, dt, v, s FROM u WHERE " + where)
		for _, name := range names {
			if got := read("SELECT id, d, dt, v, s FROM " + name + " WHERE " + where); got != want {
				t.Fatalf("%s WHERE %s:\n%s\nwant\n%s", name, where, got, want)
			}
		}
	}
	if c.PartitionPrunes()-before < 1000 {
		t.Fatalf("only %d pruned reads", c.PartitionPrunes()-before)
	}
}
