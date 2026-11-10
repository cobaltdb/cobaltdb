package integration

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func idxDiffRows(db *engine.DB, ctx context.Context, q string, args []interface{}) (string, error) {
	rows, err := db.Query(ctx, q, args...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols := rows.Columns()
	var out []string
	for rows.Next() {
		v := make([]interface{}, len(cols))
		p := make([]interface{}, len(v))
		for i := range v {
			p[i] = &v[i]
		}
		if err := rows.Scan(p...); err != nil {
			return "", err
		}
		out = append(out, fmt.Sprint(v...))
	}
	sort.Strings(out)
	return strings.Join(out, ";"), nil
}

// idxOrderedRows is idxDiffRows keeping the result order.
func idxOrderedRows(db *engine.DB, ctx context.Context, q string, args []interface{}) (string, error) {
	rows, err := db.Query(ctx, q, args...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols := rows.Columns()
	var out []string
	for rows.Next() {
		v := make([]interface{}, len(cols))
		p := make([]interface{}, len(v))
		for i := range v {
			p[i] = &v[i]
		}
		if err := rows.Scan(p...); err != nil {
			return "", err
		}
		out = append(out, fmt.Sprint(v...))
	}
	return strings.Join(out, ";"), nil
}

// TestIndexDifferential runs random inserts, updates, deletes, transactions
// and queries (equality, IN, BETWEEN, ranges, AND/OR on indexed columns) against two
// databases, one with single-column, composite, unique and non-unique
// indexes and one without, and requires identical results. It found that a
// composite index has no entry for a row with NULL in any of its columns,
// so a lookup through UNIQUE (b, d) on b missed rows whose d was NULL.
func TestIndexDifferential(t *testing.T) {
	seeds := int64(40)
	if testing.Short() {
		seeds = 5
	}
	if n, err := strconv.ParseInt(os.Getenv("COBALT_INDEX_DIFF_SEEDS"), 10, 64); err == nil && n > 0 {
		seeds = n // a longer run: COBALT_INDEX_DIFF_SEEDS=400
	}
	ctx := context.Background()
	for seed := int64(1); seed <= seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		openDB := func(name string) *engine.DB {
			path := ":memory:"
			if seed%10 == 0 { // disk: implicit transactions
				path = t.TempDir() + "/" + name + ".db"
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			return db
		}
		plain, indexed := openDB("p"), openDB("i")
		schema := "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, d INTEGER, e INTEGER NOT NULL DEFAULT 0, f TEXT NOT NULL DEFAULT '', g INTEGER, h TEXT NOT NULL DEFAULT '')"
		for _, db := range []*engine.DB{plain, indexed} {
			if _, err := db.Exec(ctx, schema); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, "CREATE TABLE u (id INTEGER PRIMARY KEY, ta INTEGER, tb TEXT, n INTEGER)"); err != nil {
				t.Fatal(err)
			}
			// A composite primary key: lookups by its leading columns.
			if _, err := db.Exec(ctx, "CREATE TABLE v (k1 INTEGER NOT NULL, k2 TEXT NOT NULL, n INTEGER, PRIMARY KEY (k1, k2))"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := indexed.Exec(ctx, "CREATE INDEX u_ta ON u (ta)"); err != nil {
			t.Fatal(err)
		}
		if _, err := indexed.Exec(ctx, "CREATE INDEX u_tb ON u (tb)"); err != nil {
			t.Fatal(err)
		}
		nextU := 1
		for _, s := range []string{
			"CREATE INDEX t_a ON t (a)", "CREATE INDEX t_b ON t (b)", "CREATE INDEX t_c ON t (c)",
			"CREATE UNIQUE INDEX t_d ON t (d)", "CREATE INDEX t_ab ON t (a, b)", "CREATE UNIQUE INDEX t_bd ON t (b, d)",
			"CREATE INDEX t_fe ON t (f, e)", "CREATE INDEX t_gb ON t (g, b)", "CREATE INDEX t_ea ON t (e, a)",
			// Prefix + ORDER BY / range on the next column (text, unique-ish).
			"CREATE INDEX t_eh ON t (e, h)", "CREATE INDEX t_feh ON t (f, e, h)",
		} {
			if _, err := indexed.Exec(ctx, s); err != nil {
				t.Fatal(s, err)
			}
		}
		nextID := 1
		val := func(col byte) interface{} {
			if rng.Intn(8) == 0 {
				return nil
			}
			switch col {
			case 'a':
				return rng.Intn(6) - 2
			case 'b':
				return []string{"x", "y", "z", "X", "", "1", "x y"}[rng.Intn(7)]
			case 'c':
				return []float64{0, 1.5, -2, 3, 1}[rng.Intn(5)]
			case 'e', 'g':
				return rng.Intn(4)
			case 'f':
				return []string{"p", "q", "r", ""}[rng.Intn(4)]
			case 'i':
				return rng.Intn(nextID+2) - 1
			default:
				return rng.Intn(40) * 7
			}
		}
		lit := func(col byte) (string, interface{}) {
			v := val(col)
			if rng.Intn(2) == 0 {
				return "?", v
			}
			switch x := v.(type) {
			case nil:
				return "NULL", nil
			case string:
				return "'" + x + "'", nil
			default:
				return fmt.Sprint(x), nil
			}
		}
		var prefix string // qualifier of cond's columns
		cond := func() (string, []interface{}) {
			cols := []byte("abcdefgiabcdefgi")
			mk := func() (string, []interface{}) {
				c := cols[rng.Intn(len(cols))]
				name := prefix + string(c)
				if c == 'i' {
					name = prefix + "id"
				}
				s, arg := lit(c)
				var args []interface{}
				if s == "?" {
					args = append(args, arg)
				}
				second := func() string {
					s2, arg2 := lit(c)
					if s2 == "?" {
						args = append(args, arg2)
					}
					return s2
				}
				switch rng.Intn(9) {
				case 7:
					return name + " IS NULL", nil
				case 8:
					return name + " IS NOT NULL", nil
				case 0:
					return fmt.Sprintf("%s = %s", s, name), args
				case 1:
					return fmt.Sprintf("%s IN (%s, %s, %s)", name, s, second(), second()), args
				case 2:
					return fmt.Sprintf("%s BETWEEN %s AND %s", name, s, second()), args
				case 3:
					op := []string{">", ">=", "<", "<="}[rng.Intn(4)]
					if rng.Intn(3) == 0 {
						return fmt.Sprintf("%s %s %s", s, op, name), args
					}
					return fmt.Sprintf("%s %s %s", name, op, s), args
				default:
					return fmt.Sprintf("%s = %s", name, s), args
				}
			}
			s, args := mk()
			for rng.Intn(3) == 0 {
				s2, a2 := mk()
				op := " AND "
				if rng.Intn(3) == 0 {
					op = " OR "
				}
				s = "(" + s + op + s2 + ")"
				args = append(args, a2...)
			}
			return s, args
		}
		for step := 0; step < 300; step++ {
			var q string
			var args []interface{}
			isQuery := false
			// Joins and subqueries: the indexed side may read t and u
			// through their indexes and primary keys; the plain side reads
			// derived tables, which never use them.
			if rng.Intn(4) == 0 {
				if rng.Intn(3) == 0 {
					q = "INSERT INTO u VALUES (?, ?, ?, ?)"
					args = []interface{}{nextU, val('a'), val('b'), val('e')}
					nextU++
					pr, perr := plain.Exec(ctx, q, args...)
					ir, ierr := indexed.Exec(ctx, q, args...)
					if (perr == nil) != (ierr == nil) || pr.RowsAffected != ir.RowsAffected {
						t.Fatalf("seed %d step %d: %s: %v / %v", seed, step, q, perr, ierr)
					}
					continue
				}
				prefix = "x."
				w, a := cond()
				prefix = ""
				join := []string{"JOIN", "LEFT JOIN", "RIGHT JOIN", "INNER JOIN"}[rng.Intn(4)]
				on := []string{"y.ta = x.a", "x.a = y.ta", "y.id = x.d", "y.tb = x.b", "y.ta = x.a AND y.n > 1", "y.id = x.g AND x.e = y.n"}[rng.Intn(6)]
				shapes := []string{
					"SELECT x.id, y.id, y.n FROM %[1]s x " + join + " %[2]s y ON " + on + " WHERE " + w,
					"SELECT y.ta, COUNT(*), SUM(x.e) FROM %[1]s x " + join + " %[2]s y ON " + on + " WHERE " + w + " GROUP BY y.ta",
					"SELECT x.id FROM %[1]s x WHERE " + w + " AND x.a IN (SELECT ta FROM %[2]s WHERE n > 0)",
					"SELECT x.id FROM %[1]s x WHERE x.id IN (SELECT n FROM %[2]s)",
					"SELECT x.id FROM %[1]s x WHERE " + w + " AND EXISTS (SELECT 1 FROM %[2]s y WHERE y.ta = x.a)",
					"SELECT x.id, (SELECT MAX(y.n) FROM %[2]s y WHERE y.id = x.g) FROM %[1]s x WHERE " + w,
					"SELECT x.id, y.id, z.id FROM %[1]s x JOIN %[2]s y ON " + on + " LEFT JOIN %[1]s z ON z.id = y.n WHERE " + w,
				}
				shape := shapes[rng.Intn(len(shapes))]
				pq := fmt.Sprintf(shape, "(SELECT * FROM t)", "(SELECT * FROM u)")
				iq := fmt.Sprintf(shape, "t", "u")
				p, perr := idxDiffRows(plain, ctx, pq, a)
				ix, ierr := idxDiffRows(indexed, ctx, iq, a)
				if (perr == nil) != (ierr == nil) || p != ix {
					pi, _ := idxDiffRows(plain, ctx, iq, a)
					ip, _ := idxDiffRows(indexed, ctx, pq, a)
					t.Logf("plain db, base tables: %s\nindexed db, derived tables: %s", pi, ip)
					dt, _ := idxDiffRows(plain, ctx, "SELECT id, a, e FROM t", nil)
					du, _ := idxDiffRows(plain, ctx, "SELECT id, ta FROM u", nil)
					t.Logf("t: %s\nu: %s", dt, du)
					t.Fatalf("seed %d step %d: %s %v\n plain:   %s %v\n indexed: %s %v", seed, step, iq, a, p, perr, ix, ierr)
				}
				continue
			}
			if rng.Intn(6) == 0 {
				// Ordered prefix walks and ranges (catalog_order_composite.go,
				// compositeRangeKeys): the order is compared too. The plain
				// side reads a derived table (no index).
				ev, fv := rng.Intn(4), []string{"p", "q", "r", ""}[rng.Intn(4)]
				lo := fmt.Sprintf("h%05d", rng.Intn(100000))
				shapes := []struct {
					q    string
					args []interface{}
				}{
					{"SELECT id, h FROM %s x WHERE e = ? ORDER BY h DESC LIMIT 7", []interface{}{ev}},
					{"SELECT id, h FROM %s x WHERE e = ? ORDER BY h LIMIT 5 OFFSET 2", []interface{}{ev}},
					{"SELECT id, h FROM %s x WHERE f = ? AND e = ? ORDER BY h DESC LIMIT 4", []interface{}{fv, ev}},
					{"SELECT id, h FROM %s x WHERE x.e = ? AND x.a IS NULL ORDER BY x.h LIMIT 6", []interface{}{ev}},
					{"SELECT id, h FROM %s x WHERE e = ? AND h >= ? ORDER BY id", []interface{}{ev, lo}},
					{"SELECT id FROM %s x WHERE e = ? AND h BETWEEN ? AND 'h9' ORDER BY id", []interface{}{ev, lo}},
					{"SELECT id FROM %s x WHERE e = ? AND id IN (3, 5, 8, 13) ORDER BY id", []interface{}{ev}},
					{"SELECT COUNT(*) FROM %s x WHERE g IS NULL AND b = 'x'", nil},
				}
				sh := shapes[rng.Intn(len(shapes))]
				p, perr := idxOrderedRows(plain, ctx, fmt.Sprintf(sh.q, "(SELECT * FROM t)"), sh.args)
				ix, ierr := idxOrderedRows(indexed, ctx, fmt.Sprintf(sh.q, "t"), sh.args)
				if (perr == nil) != (ierr == nil) || p != ix {
					t.Fatalf("seed %d step %d: %s %v\n plain:   %s %v\n indexed: %s %v", seed, step, sh.q, sh.args, p, perr, ix, ierr)
				}
				continue
			}
			if rng.Intn(8) == 0 {
				// Composite primary key v: writes, then lookups by a prefix
				// or the whole key against a derived table.
				k1, k2 := rng.Intn(5), []string{"a", "b", "c", "d"}[rng.Intn(4)]
				if rng.Intn(2) == 0 {
					w := []string{"INSERT INTO v VALUES (?, ?, ?)", "DELETE FROM v WHERE k1 = ? AND k2 = ? AND n IS NOT NULL", "UPDATE v SET n = n + 1 WHERE k1 = ? AND k2 = ? AND ? IS NOT NULL"}[rng.Intn(3)]
					a := []interface{}{k1, k2, rng.Intn(9)}
					if strings.HasPrefix(w, "DELETE") {
						a = a[:2]
					}
					pr, perr := plain.Exec(ctx, w, a...)
					ir, ierr := indexed.Exec(ctx, w, a...)
					if (perr == nil) != (ierr == nil) || (perr == nil && pr.RowsAffected != ir.RowsAffected) {
						t.Fatalf("seed %d step %d: %s %v: %v / %v", seed, step, w, a, perr, ierr)
					}
					continue
				}
				qs := []string{"SELECT k1, k2, n FROM %s x WHERE k1 = ? ORDER BY k2", "SELECT n FROM %s x WHERE k1 = ? AND k2 = ?", "SELECT COUNT(*) FROM %s x WHERE k1 = ? AND n > 2"}
				qi := rng.Intn(len(qs))
				a := []interface{}{k1}
				if qi == 1 {
					a = append(a, k2)
				}
				p, perr := idxOrderedRows(plain, ctx, fmt.Sprintf(qs[qi], "(SELECT * FROM v)"), a)
				ix, ierr := idxOrderedRows(indexed, ctx, fmt.Sprintf(qs[qi], "v"), a)
				if (perr == nil) != (ierr == nil) || p != ix {
					t.Fatalf("seed %d step %d: %s %v\n plain:   %s %v\n indexed: %s %v", seed, step, qs[qi], a, p, perr, ix, ierr)
				}
				continue
			}
			switch r := rng.Intn(10); {
			case r < 3:
				q = "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
				var d interface{} = nextID * 7 // unique: unique indexes reject nothing
				if rng.Intn(4) == 0 {
					d = nil
				}
				e, f := val('e'), val('f')
				if e == nil {
					e = 0
				}
				if f == nil {
					f = ""
				}
				h := fmt.Sprintf("h%05d", rng.Intn(100000)) // ORDER BY h: almost no ties
				args = []interface{}{nextID, val('a'), val('b'), val('c'), d, e, f, val('g'), h}
				nextID++
			case r < 4:
				w, a := cond()
				set := []string{"a = a + 1, b = b || 'u'", "e = e + 1, f = f || 'p'", "g = NULL", "b = NULL", "g = 2"}[rng.Intn(5)]
				q, args = "UPDATE t SET "+set+" WHERE "+w, a
			case r < 5:
				if rng.Intn(4) == 0 {
					q = []string{"BEGIN", "COMMIT", "ROLLBACK"}[rng.Intn(3)]
					break
				}
				w, a := cond()
				q, args = "DELETE FROM t WHERE "+w, a
			case r < 6:
				w, a := cond()
				// COUNT(*), the aggregate fast path and the GROUP BY path
				// read index candidates too.
				agg := []string{"COUNT(*)", "SUM(e), MIN(a), MAX(b)", "a, COUNT(*), SUM(e)", "COUNT(DISTINCT a), AVG(e) + 1"}[rng.Intn(4)]
				q, args, isQuery = "SELECT "+agg+" FROM t WHERE "+w, a, true
				if strings.HasPrefix(agg, "a,") {
					q += " GROUP BY a"
				}
			default:
				w, a := cond()
				q, args, isQuery = "SELECT * FROM t WHERE "+w, a, true
			}
			if isQuery {
				p, perr := idxDiffRows(plain, ctx, q, args)
				ix, ierr := idxDiffRows(indexed, ctx, q, args)
				if (perr == nil) != (ierr == nil) || p != ix {
					t.Fatalf("seed %d step %d: %s %v\n plain:   %s %v\n indexed: %s %v", seed, step, q, args, p, perr, ix, ierr)
				}
				continue
			}
			pr, perr := plain.Exec(ctx, q, args...)
			ir, ierr := indexed.Exec(ctx, q, args...)
			if q == "BEGIN" || q == "COMMIT" || q == "ROLLBACK" {
				continue // may fail alike outside/inside a transaction
			}
			if (perr == nil) != (ierr == nil) || pr.RowsAffected != ir.RowsAffected {
				pa, _ := idxDiffRows(plain, ctx, "SELECT * FROM t", nil)
				ia, _ := idxDiffRows(indexed, ctx, "SELECT * FROM t", nil)
				t.Logf("after: plain   %s\nafter: indexed %s", pa, ia)
				t.Fatalf("seed %d step %d: %s %v\n plain: %d %v\n indexed: %d %v", seed, step, q, args, pr.RowsAffected, perr, ir.RowsAffected, ierr)
			}
		}
		_, _ = plain.Exec(ctx, "COMMIT")
		_, _ = indexed.Exec(ctx, "COMMIT")
		full, _ := idxDiffRows(plain, ctx, "SELECT * FROM t", nil)
		full2, _ := idxDiffRows(indexed, ctx, "SELECT * FROM t", nil)
		if full != full2 {
			t.Fatalf("seed %d: final tables differ", seed)
		}
		plain.Close()
		indexed.Close()
	}
}
