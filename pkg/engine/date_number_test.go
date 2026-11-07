package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Date functions read an integer other than 6/8/12/14 digits as Unix
// seconds, so DATE(1) and DATE_ADD(0, INTERVAL 1 DAY) gave 1970 dates and
// DATE(101) was 1970-01-01. MySQL reads every integer as a date number:
// 101 is 2000-01-01 (YYMMDD with leading zeros), and 1, 0, 100 and
// negatives are no date (NULL). The year-only strings '2024' and
// '2024-01' are no date in MySQL either. SQLite's DATE(n, 'unixepoch')
// still reads Unix seconds. Results are MySQL 8.4's.
func TestDateFunctionsReadMySQLDateNumbers(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []struct{ sql, want string }{
		{"SELECT DATE(1), DATE(101), DATE(10101), DATE(991231), DATE(20240131), DATE_ADD(0, INTERVAL 1 DAY), DATE_ADD(100, INTERVAL 1 DAY), DATE(19700101), YEAR(5), DATE(-1)",
			"<nil> 2000-01-01 2001-01-01 1999-12-31 2024-01-31 <nil> <nil> 1970-01-01 <nil> <nil>"},
		{"SELECT DATE(691231), DATE(700101), DATE(699999), DATE(10000101), DATE(240131123045), DATE(20240131123045), DATE(1231), DATE(99991231), DATE(20241301)",
			"2069-12-31 1970-01-01 <nil> 1000-01-01 2024-01-31 2024-01-31 2000-12-31 9999-12-31 <nil>"},
		{"SELECT DATE_ADD(20240131, INTERVAL 1 MONTH), DATEDIFF(20240301, 20240201), DAYOFWEEK(20240131), MONTH(240615), TIMESTAMPDIFF(DAY, 20240101, 20240201)",
			"2024-02-29 29 4 6 31"},
		{"SELECT DATE('2024'), DATE('20240131'), YEAR('2024'), DATE('2024-01'), DATE(2024)",
			"<nil> 2024-01-31 <nil> <nil> <nil>"},
		{"SELECT DATE(1710460800, 'unixepoch'), UNIX_TIMESTAMP(20240101)", "2024-03-15 1704067200"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for _, v := range vals {
				out = append(out, fmt.Sprint(v))
			}
		}
		rows.Close()
		if got := strings.Join(out, " "); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
