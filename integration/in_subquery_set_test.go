package integration

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// An uncorrelated `x IN (SELECT ...)` compared x with every value of the
// subquery for every outer row: 7 s for 50,000 rows against 25,000 values.
// Its values are now indexed once per statement, and each candidate is
// confirmed with the usual comparison. Results must match the row-by-row
// evaluation, which a correlated (never cached) form of the same subquery
// still uses, across mixed types: integers, floats, numeric and other
// strings, NULLs and booleans.
func TestInSubqueryValueSetMatchesScan(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE o (id INT PRIMARY KEY, x TEXT, n TEXT)")
	mustExec(t, db, ctx, "CREATE TABLE s (id INT PRIMARY KEY, v TEXT, w REAL, b BOOLEAN)")
	rng := rand.New(rand.NewSource(7))
	pick := func() string {
		switch rng.Intn(9) {
		case 0:
			return "NULL"
		case 1:
			return fmt.Sprint(rng.Intn(20))
		case 2:
			return fmt.Sprintf("%d.5", rng.Intn(20))
		case 3:
			return fmt.Sprintf("'%d'", rng.Intn(20))
		case 4:
			return fmt.Sprintf("'%d.0'", rng.Intn(20))
		case 5:
			return "'abc'"
		case 6:
			return "'-0'"
		case 7:
			return "TRUE"
		default:
			return fmt.Sprintf("'k%d'", rng.Intn(5))
		}
	}
	var ov, sv []string
	for i := 0; i < 300; i++ {
		ov = append(ov, fmt.Sprintf("(%d, %s, %s)", i, pick(), pick()))
		sv = append(sv, fmt.Sprintf("(%d, %s, %d.%d, %s)", i, pick(), rng.Intn(20), rng.Intn(2)*5, []string{"TRUE", "FALSE", "NULL"}[rng.Intn(3)]))
	}
	mustExec(t, db, ctx, "INSERT INTO o VALUES "+strings.Join(ov, ","))
	mustExec(t, db, ctx, "INSERT INTO s VALUES "+strings.Join(sv, ","))
	for _, outer := range []string{"o.x", "o.n", "o.id"} {
		for _, inner := range []string{"v", "w", "b", "id"} {
			for _, not := range []string{"", "NOT "} {
				q := "SELECT COUNT(*), SUM(o.id) FROM o WHERE " + outer + " " + not + "IN (SELECT " + inner + " FROM s%s)"
				set := rowsToStr(t, db, ctx, fmt.Sprintf(q, ""))
				scan := rowsToStr(t, db, ctx, fmt.Sprintf(q, " WHERE o.id = o.id"))
				if set != scan {
					t.Errorf("%s: value set %s, row by row %s", fmt.Sprintf(q, ""), set, scan)
				}
			}
		}
	}
}
