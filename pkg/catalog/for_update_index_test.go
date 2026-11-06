package catalog

import (
	"strconv"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SELECT ... FOR UPDATE locks the rows it returns in a second pass over the
// table, and that pass always read (and sorted) the whole table, even for
// `WHERE id = ?`: on 20,000 rows it cost 12.9 ms against 85 µs for the
// same SELECT without FOR UPDATE. It now reads the rows an index or the
// primary key finds, and still locks exactly the matching rows.
func TestForUpdateLocksThroughIndex(t *testing.T) {
	cat := newTestCatalog(t)
	for _, sql := range []string{
		"CREATE TABLE acc (id INT PRIMARY KEY, owner TEXT, bal INT)",
		"CREATE INDEX acc_owner ON acc (owner)",
		"INSERT INTO acc VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'c', 40)",
	} {
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		sql      string
		args     []interface{}
		locked   []int64
		fullScan bool
	}{
		{"SELECT bal FROM acc WHERE id = ? FOR UPDATE", []interface{}{int64(2)}, []int64{2}, false},
		{"SELECT bal FROM acc a WHERE a.id IN (1, 4) FOR UPDATE", nil, []int64{1, 4}, false},
		{"SELECT bal FROM acc WHERE owner = 'a' AND bal > 15 FOR UPDATE", nil, []int64{3}, false},
		{"SELECT bal FROM acc WHERE id = 99 FOR UPDATE", nil, nil, false},
		{"SELECT bal FROM acc WHERE bal >= 30 FOR UPDATE", nil, []int64{3, 4}, true},
	} {
		t.Run(c.sql, func(t *testing.T) {
			cat.BeginTransaction(1)
			defer cat.RollbackTransaction()
			parsed, err := query.Parse(c.sql)
			if err != nil {
				t.Fatal(err)
			}
			before := cat.forUpdateFullScans.Load()
			if _, rows, err := cat.Select(parsed.(*query.SelectStmt), c.args); err != nil || len(rows) != len(c.locked) {
				t.Fatalf("rows=%v err=%v, want %d rows", rows, err, len(c.locked))
			}
			if scanned := cat.forUpdateFullScans.Load() > before; scanned != c.fullScan {
				t.Errorf("read the whole table: %v, want %v", scanned, c.fullScan)
			}
			ts := cat.getCurrentTxn()
			got := map[string]bool{}
			for wk := range ts.readValues {
				if wk.TreeName == "acc" {
					got[displayRowKey(wk.Key)] = true
				}
			}
			ok := len(got) == len(c.locked)
			for _, id := range c.locked {
				ok = ok && got[strconv.FormatInt(id, 10)]
			}
			if !ok {
				t.Errorf("rows in the read set: %v, want %v", got, c.locked)
			}
		})
	}
}
