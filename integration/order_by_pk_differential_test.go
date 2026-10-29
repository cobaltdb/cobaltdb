package integration

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ORDER BY <integer primary key> [DESC] LIMIT n and MIN/MAX of the key
// walk the table's sorted keys instead of reading the table. Each query is compared with the same
// query ordered by id + 0, which the walk does not serve, across random
// inserts, updates, deletes (tombstones stay in the tree), transactions
// and a negative key.
func TestOrderByPrimaryKeyLimitDifferential(t *testing.T) {
	ctx := context.Background()
	for seed := int64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewSource(seed))
		path := ":memory:"
		if seed%3 == 0 {
			path = t.TempDir() + "/opk.db"
		}
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT)")
		for i := 1; i <= 300; i++ {
			mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO t VALUES (%d, %d, 'v%d')", i*3, rng.Intn(10), rng.Intn(50)))
		}
		inTxn := false
		for step := 0; step < 200; step++ {
			switch r := rng.Intn(12); {
			case r == 0:
				_, _ = db.Exec(ctx, fmt.Sprintf("DELETE FROM t WHERE id BETWEEN %d AND %d", rng.Intn(900), rng.Intn(900)))
			case r == 1:
				_, _ = db.Exec(ctx, fmt.Sprintf("INSERT INTO t VALUES (%d, %d, 'n')", rng.Intn(1200), rng.Intn(10)))
			case r == 2:
				_, _ = db.Exec(ctx, fmt.Sprintf("UPDATE t SET k = k + 1 WHERE id %% 7 = %d", rng.Intn(7)))
			case r == 3:
				stmt := "BEGIN"
				if inTxn {
					stmt = []string{"COMMIT", "ROLLBACK"}[rng.Intn(2)]
				}
				if _, err := db.Exec(ctx, stmt); err == nil {
					inTxn = !inTxn
				}
			case r == 4 && seed%4 == 0:
				_, _ = db.Exec(ctx, "INSERT INTO t VALUES (-5, 1, 'neg')")
			case r == 5:
				// MIN/MAX of the key read the ends of the sorted keys.
				fn := []string{"MIN", "MAX"}[rng.Intn(2)]
				got := rowsToStr(t, db, ctx, "SELECT "+fn+"(id) FROM t")
				want := rowsToStr(t, db, ctx, "SELECT "+fn+"(id + 0) FROM t")
				if got != want {
					t.Fatalf("seed %d step %d: %s(id) = %s, want %s", seed, step, fn, got, want)
				}
			default:
				where := []string{"", " WHERE k = 3", " WHERE v > 'v2'", " WHERE k < 0"}[rng.Intn(4)]
				dir := []string{"", " DESC"}[rng.Intn(2)]
				limit := fmt.Sprintf(" LIMIT %d", 1+rng.Intn(20))
				if rng.Intn(3) == 0 {
					limit += fmt.Sprintf(" OFFSET %d", rng.Intn(30))
				}
				q := "SELECT id, k, v FROM t" + where + " ORDER BY id" + dir + limit
				ref := "SELECT id, k, v FROM t" + where + " ORDER BY id + 0" + dir + limit
				got, want := rowsToStr(t, db, ctx, q), rowsToStr(t, db, ctx, ref)
				if got != want {
					t.Fatalf("seed %d step %d: %s\n got:  %s\n want: %s", seed, step, q, got, want)
				}
			}
		}
		_ = db.Close()
	}
}
