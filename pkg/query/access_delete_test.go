package query

import (
	"sort"
	"strings"
	"testing"
)

// Every target of a multi-table DELETE needs the DELETE privilege, and a
// FROM table that is only joined needs SELECT. DELETE a, b FROM a JOIN b
// used to check b for reading only, so a user with SELECT on b could delete
// its rows.
func TestMultiTableDeleteAccess(t *testing.T) {
	for sql, want := range map[string]string{
		"DELETE a, b FROM a JOIN b ON b.aid = a.id":                     "a:DELETE b:DELETE b:SELECT",
		"DELETE b FROM a, b WHERE a.id = b.aid":                         "a:SELECT b:DELETE b:SELECT",
		"DELETE y FROM a x, b y WHERE y.aid = x.id":                     "a:SELECT b:DELETE b:SELECT",
		"DELETE x FROM a x JOIN b y ON y.aid = x.id":                    "a:DELETE b:SELECT",
		"DELETE c FROM a JOIN b ON b.aid = a.id JOIN c ON c.bid = b.id": "a:SELECT b:SELECT c:DELETE c:SELECT",
	} {
		stmt, err := Parse(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		checks, admin, _ := RequiredTableAccess(stmt)
		if admin {
			t.Fatalf("%s: admin-only", sql)
		}
		var got []string
		seen := map[string]bool{}
		for _, c := range checks {
			k := strings.ToLower(c.Table) + ":" + c.Action
			if !seen[k] {
				seen[k] = true
				got = append(got, k)
			}
		}
		sort.Strings(got)
		if strings.Join(got, " ") != want {
			t.Errorf("%s: %s, want %s", sql, strings.Join(got, " "), want)
		}
	}
}
