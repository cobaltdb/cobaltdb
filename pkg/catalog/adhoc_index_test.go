package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A correlated subquery on a column without an index read the inner table
// in full once per outer row: `UPDATE c SET total = (SELECT SUM(amount)
// FROM o WHERE o.cid = c.id)` took 2.5 minutes for 4,000 x 40,000 rows.
// A column probed by equality again and again in one call now gets a
// statement index (adhocIndexKeys). Every statement here must give the
// same result with statement indexes off, including writes to the probed
// table during the statement (UPDATE of the probed column, a trigger),
// case-insensitive columns and numeric strings compared with integers.
func TestStatementIndexMatchesScan(t *testing.T) {
	run := func(off bool) ([]string, int64) {
		adhocIndexesOff = off
		defer func() { adhocIndexesOff = false }()
		cat, _ := createCatalogWithTxnManager(t)
		exec := func(sql string) {
			t.Helper()
			if _, err := cat.ExecuteQuery(sql); err != nil {
				t.Fatal(sql, err)
			}
		}
		var out []string
		sel := func(sql string) {
			t.Helper()
			parsed, err := query.Parse(sql)
			if err != nil {
				t.Fatal(sql, err)
			}
			_, rows, err := cat.Select(parsed.(*query.SelectStmt), nil)
			if err != nil {
				t.Fatal(sql, err)
			}
			var sb strings.Builder
			for _, r := range rows {
				sb.WriteString(fmt.Sprint(r...))
				sb.WriteByte('|')
			}
			out = append(out, sql+" => "+sb.String())
		}
		exec("CREATE TABLE c (id INT PRIMARY KEY, tag VARCHAR(10) COLLATE utf8mb4_general_ci, total INT, code TEXT)")
		exec("CREATE TABLE o (id INT PRIMARY KEY, cid INT, tag VARCHAR(10) COLLATE utf8mb4_general_ci, amount INT, ref TEXT)")
		// The trigger probes c by code and moves rows to another code: later
		// firings must find rows moved after the statement index was built.
		exec("CREATE TRIGGER o_ins AFTER INSERT ON o FOR EACH ROW BEGIN UPDATE c SET total = total + NEW.amount, code = CAST(NEW.amount AS CHAR) WHERE code = NEW.ref; END")
		var cs, os []string
		for i := 0; i < 300; i++ {
			cs = append(cs, fmt.Sprintf("(%d, 'Tag%d', 0, '%d')", i, i%40, i%120))
		}
		for i := 0; i < 1500; i++ {
			ref := fmt.Sprintf("'%d'", i%350)
			if i%9 == 0 {
				ref = "NULL"
			}
			os = append(os, fmt.Sprintf("(%d, %d, 'tag%d', %d, %s)", i, (i*7)%330, i%55, i%97, ref))
		}
		exec("INSERT INTO c VALUES " + strings.Join(cs, ","))
		exec("INSERT INTO o VALUES " + strings.Join(os, ","))

		// Read-only calls: statement indexes without a transaction.
		sel("SELECT id, (SELECT SUM(amount) FROM o WHERE o.cid = c.id) FROM c ORDER BY id")
		sel("SELECT COUNT(*) FROM c WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.tag = c.tag)")
		sel("SELECT COUNT(*) FROM c WHERE EXISTS (SELECT 1 FROM o WHERE o.ref = c.id)")
		sel("SELECT id FROM c WHERE (SELECT COUNT(*) FROM o WHERE o.cid = c.id AND o.amount > 40) > 3 ORDER BY id")

		cat.BeginTransaction(1)
		exec("UPDATE c SET total = (SELECT COALESCE(SUM(amount), 0) FROM o WHERE o.cid = c.id)")
		var more []string
		for i := 1500; i < 1700; i++ {
			more = append(more, fmt.Sprintf("(%d, %d, 'TAG%d', %d, '%d')", i, i%300, i%55, i%13, i%120))
		}
		exec("INSERT INTO o VALUES " + strings.Join(more, ",")) // the trigger updates c by code
		exec("UPDATE o SET cid = cid + 1 WHERE amount < (SELECT COUNT(*) FROM o o2 WHERE o2.cid = o.cid)")
		exec("DELETE FROM c WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.cid = c.id AND o.amount > 50)")
		sel("SELECT * FROM c ORDER BY id")
		sel("SELECT * FROM o ORDER BY id")
		sel("SELECT id, (SELECT MAX(o.id) FROM o WHERE o.tag = c.tag) FROM c ORDER BY id")
		if err := cat.RollbackTransaction(); err != nil {
			t.Fatal(err)
		}
		return out, cat.adhocIndexesBuilt.Load()
	}
	scan, _ := run(true)
	indexed, built := run(false)
	for i := range scan {
		if scan[i] != indexed[i] {
			t.Errorf("statement index changed a result:\n scan:    %.300s\n indexed: %.300s", scan[i], indexed[i])
		}
	}
	if built == 0 {
		t.Error("no statement index was built")
	}
}
