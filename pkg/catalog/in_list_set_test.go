package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A long `x IN (constants)` evaluated and compared every item for every
// row: 2,000 items over 40,000 rows took 2.7 s. Lists of 32+ literals or
// placeholders now become a value set once per statement (EvalInList),
// shared with parallel workers (lendSubqueryCache), and each row is a hash
// lookup. The answers must stay EvalIn's: numeric strings equal numbers,
// NULL items make a miss NULL, case-insensitive columns fold.
func TestLongInListsUseValueSet(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%v", parallel), func(t *testing.T) {
			cat, _ := createCatalogWithTxnManager(t)
			if parallel {
				cat.SetParallelOptions(4, 100)
			}
			exec := func(sql string) {
				t.Helper()
				if _, err := cat.ExecuteQuery(sql); err != nil {
					t.Fatal(sql, err)
				}
			}
			exec("CREATE TABLE t (id INT PRIMARY KEY, n INT, s TEXT, ci VARCHAR(20) COLLATE utf8mb4_general_ci)")
			var rows []string
			for i := 0; i < 3000; i++ {
				n := fmt.Sprint(i % 100)
				if i%11 == 0 {
					n = "NULL"
				}
				rows = append(rows, fmt.Sprintf("(%d, %s, '%d', 'Name%d')", i, n, i, i%50))
			}
			exec("INSERT INTO t VALUES " + strings.Join(rows, ","))

			list := func(n int, item func(i int) string) string {
				var items []string
				for i := 0; i < n; i++ {
					items = append(items, item(i))
				}
				return strings.Join(items, ", ")
			}
			count := func(where string, args ...interface{}) string {
				t.Helper()
				parsed, err := query.Parse("SELECT COUNT(*) FROM t WHERE " + where)
				if err != nil {
					t.Fatal(err)
				}
				_, res, err := cat.Select(parsed.(*query.SelectStmt), args)
				if err != nil {
					t.Fatal(where, err)
				}
				return fmt.Sprint(res[0][0])
			}
			// n is i%100 except NULL for multiples of 11 (273 rows).
			evens := list(50, func(i int) string { return fmt.Sprint(i * 2) })
			before := cat.inListSetsBuilt.Load()
			for _, c := range []struct{ where, want string }{
				{"n IN (" + evens + ")", "1363"},
				{"n NOT IN (" + evens + ")", "1364"},
				{"n IN (" + list(50, func(i int) string { return fmt.Sprintf("'%d'", i*2) }) + ")", "1363"}, // numeric strings
				{"n IN (" + evens + ", NULL)", "1363"},
				{"n NOT IN (" + evens + ", NULL)", "0"},                                                             // a miss is NULL
				{"s IN (" + list(40, func(i int) string { return fmt.Sprint(i * 100) }) + ")", "30"},                // numbers vs text
				{"ci IN (" + list(40, func(i int) string { return fmt.Sprintf("'NAME%d'", i) }) + ")", "2400"},      // folds
				{"id IN (" + list(40, func(i int) string { return fmt.Sprintf("%d.0", i*75) }) + ")", "40"},         // 0.0 = 0
				{"n * 2 IN (" + list(40, func(i int) string { return fmt.Sprint(i * 4) }) + ") AND id < 100", "36"}, // expression
			} {
				if got := count(c.where); got != c.want {
					t.Errorf("WHERE %.60s...: count %s, want %s", c.where, got, c.want)
				}
			}
			if built := cat.inListSetsBuilt.Load() - before; built < 9 || built > 9*8 {
				t.Errorf("%d IN list sets built for 9 statements; want about one per statement (and worker), not one per row", built)
			}

			// One parsed statement run with new arguments sees the new values.
			ph := list(40, func(int) string { return "?" })
			parsed, err := query.Parse("SELECT COUNT(*) FROM t WHERE id IN (" + ph + ")")
			if err != nil {
				t.Fatal(err)
			}
			for _, base := range []int{0, 2980} {
				args := make([]interface{}, 40)
				for i := range args {
					args[i] = int64(base + i)
				}
				_, res, err := cat.Select(parsed.(*query.SelectStmt), args)
				if err != nil {
					t.Fatal(err)
				}
				want := "40"
				if base == 2980 {
					want = "20" // ids stop at 2999
				}
				if got := fmt.Sprint(res[0][0]); got != want {
					t.Errorf("placeholders from %d: count %s, want %s", base, got, want)
				}
			}
		})
	}
}
