package integration

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Text index ranges (also LIKE 'prefix%') and ORDER BY ... LIMIT walks. String index keys sort
// like the values, so `created >= a AND created < b` and `ORDER BY created
// DESC LIMIT n` on an indexed DATETIME/VARCHAR column read a slice of the
// index instead of the whole table (63 ms and 100 ms on 100,000 rows
// before). Each query is compared with the same query on a copy of the
// table without indexes, across NULLs, numbers stored in a TEXT column, a
// case-insensitive column, deletes, updates and transactions. Only the
// ordered column is selected: rows tied on it may come in any order.
func TestTextIndexRangeAndOrderDifferential(t *testing.T) {
	ctx := context.Background()
	for seed := int64(1); seed <= 16; seed++ {
		rng := rand.New(rand.NewSource(seed))
		path := ":memory:"
		if seed%8 == 0 {
			path = t.TempDir() + "/tio.db"
		}
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		cols := "(id INT PRIMARY KEY, d DATETIME NOT NULL, s VARCHAR(10), n VARCHAR(10) NOT NULL, ci VARCHAR(10) COLLATE utf8mb4_general_ci"
		mustExec(t, db, ctx, "CREATE TABLE t "+cols+", KEY kd (d), KEY ks (s), KEY kn (n), KEY kc (ci))")
		mustExec(t, db, ctx, "CREATE TABLE u "+cols+")")
		both := func(stmt string) error { // the same write on t and u
			if _, err := db.Exec(ctx, fmt.Sprintf(stmt, "t")); err != nil {
				return err
			}
			_, err := db.Exec(ctx, fmt.Sprintf(stmt, "u"))
			return err
		}
		strs := []string{"a", "B", "b", "ab", "Abc", "z", "", "m", "é", "E", "😀", "é😀"}
		day := func() string {
			return fmt.Sprintf("2024-%02d-%02d %02d:00:00", 1+rng.Intn(3), 1+rng.Intn(28), rng.Intn(24))
		}
		str := func(null bool) string {
			if null && rng.Intn(6) == 0 {
				return "NULL"
			}
			return "'" + strs[rng.Intn(len(strs))] + "'"
		}
		num := func() string {
			if rng.Intn(5) == 0 {
				return fmt.Sprint(rng.Intn(20)) // a number in a TEXT column
			}
			return str(false)
		}
		nextID := 1
		insert := func() {
			if err := both(fmt.Sprintf("INSERT INTO %%s VALUES (%d, '%s', %s, %s, %s)", nextID, day(), str(true), num(), str(true))); err != nil {
				t.Fatal(err)
			}
			nextID++
		}
		for i := 0; i < 300; i++ {
			insert()
		}
		inTxn := false
		for step := 0; step < 250; step++ {
			switch r := rng.Intn(14); {
			case r == 0:
				_ = both(fmt.Sprintf("DELETE FROM %%s WHERE id %%%% 9 = %d", rng.Intn(9)))
			case r == 1:
				insert()
			case r == 2:
				_ = both(fmt.Sprintf("UPDATE %%s SET d = '%s', s = %s WHERE id %%%% 11 = %d", day(), str(true), rng.Intn(11)))
			case r == 3:
				stmt := "BEGIN"
				if inTxn {
					stmt = []string{"COMMIT", "ROLLBACK"}[rng.Intn(2)]
				}
				if _, err := db.Exec(ctx, stmt); err == nil {
					inTxn = !inTxn
				}
			default:
				col := []string{"d", "s", "n", "ci"}[rng.Intn(4)]
				var bound func() string
				if col == "d" {
					bound = func() string { return "'" + day() + "'" }
				} else {
					bound = func() string { return str(false) }
				}
				var where string
				switch rng.Intn(7) {
				case 6:
					like := strs[rng.Intn(len(strs))] + []string{"%", "_%", "%b", ""}[rng.Intn(4)]
					where = fmt.Sprintf(" WHERE %s LIKE '%s'", col, like)
				case 0:
					where = fmt.Sprintf(" WHERE %s >= %s AND %s < %s", col, bound(), col, bound())
				case 1:
					where = fmt.Sprintf(" WHERE %s BETWEEN %s AND %s", col, bound(), bound())
				case 2:
					where = fmt.Sprintf(" WHERE %s %s %s", col, []string{">", ">=", "<", "<="}[rng.Intn(4)], bound())
				case 3:
					where = fmt.Sprintf(" WHERE id %% 3 = %d", rng.Intn(3))
				}
				q := "SELECT %[1]s FROM %[2]s" + where
				if rng.Intn(2) == 0 {
					q += fmt.Sprintf(" ORDER BY %%[1]s%s LIMIT %d", []string{"", " DESC"}[rng.Intn(2)], 1+rng.Intn(15))
					if rng.Intn(3) == 0 {
						q += fmt.Sprintf(" OFFSET %d", rng.Intn(10))
					}
				} else {
					q += " ORDER BY %[1]s"
				}
				got, err := idxDiffOrdered(db, ctx, fmt.Sprintf(q, col, "t"))
				want, err2 := idxDiffOrdered(db, ctx, fmt.Sprintf(q, col, "u"))
				if (err == nil) != (err2 == nil) || got != want {
					t.Fatalf("seed %d step %d: %s\n indexed: %s %v\n scanned: %s %v", seed, step, fmt.Sprintf(q, col, "t"), got, err, want, err2)
				}
			}
		}
		_ = db.Close()
	}
}

// idxDiffOrdered returns the rows in order, each folded the way the column
// compares (the ci column's case variants may come in any order).
func idxDiffOrdered(db *engine.DB, ctx context.Context, q string) (string, error) {
	rows, err := db.Query(ctx, q)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			return "", err
		}
		s := fmt.Sprint(v)
		if strings.Contains(q, "SELECT ci ") {
			s = strings.NewReplacer("é", "e").Replace(strings.ToLower(s))
		}
		out = append(out, s)
	}
	return strings.Join(out, ","), nil
}

// The timeline queries an application runs read the index, not the table.
func TestTextIndexQueriesDoNotScan(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE p (id INT PRIMARY KEY, created DATETIME NOT NULL, title VARCHAR(20), KEY kc (created), KEY kt (title))")
	var sb strings.Builder
	for i := 0; i < 2000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, '2024-%02d-%02d 10:00:00', 't%04d')", i, 1+i%12, 1+i%28, i)
	}
	mustExec(t, db, ctx, "INSERT INTO p VALUES "+sb.String())
	for q, want := range map[string]string{
		"SELECT COUNT(*) FROM p WHERE created >= '2024-03-03' AND created < '2024-03-04'":    "24",
		"SELECT COUNT(*) FROM p WHERE p.created BETWEEN '2024-03-03' AND '2024-03-03 23:59'": "24",
		"SELECT created FROM p ORDER BY created DESC LIMIT 2":                                "2024-12-28 10:00:00;2024-12-28 10:00:00",
		"SELECT title FROM p WHERE title > 't1995' ORDER BY title":                           "t1996;t1997;t1998;t1999",
		"SELECT title FROM p ORDER BY title LIMIT 3 OFFSET 1":                                "t0001;t0002;t0003",
		"SELECT COUNT(*) FROM p WHERE title LIKE 't199%'":                                    "10",
	} {
		before := db.StatusVariables()["Select_scan"]
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
		if n := db.StatusVariables()["Select_scan"] - before; n != 0 {
			t.Errorf("%s: %d full table reads", q, n)
		}
	}
}
