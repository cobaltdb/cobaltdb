package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// CAST to DATETIME and TIME returned the value as given ('2024-01-01'
// without its time, '12:30' without seconds, '5:6:7' unpadded), ignored
// the fractional precision, and CAST(20240101 AS DATE) read the number as
// Unix seconds (1970-08-23). Results are MySQL 8.4's.
func TestTemporalCast(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []struct{ sql, want string }{
		{"SELECT CAST('2024-01-01' AS DATETIME), CAST('2024-01-01 5:6:7' AS DATETIME), CAST('2024-01-01 05:06:07.5' AS DATETIME), CAST('2024-01-01 05:06:07' AS DATE), CAST(20240101 AS DATE), CAST('2024-01-01' AS DATETIME(3)), CAST('12:30' AS TIME), TIMESTAMP('2024-01-01'), DATE('2024-01-01 10:00:00')",
			"2024-01-01 00:00:00|2024-01-01 05:06:07|2024-01-01 05:06:08|2024-01-01|2024-01-01|2024-01-01 00:00:00.000|12:30:00|2024-01-01 00:00:00|2024-01-01"},
		{"SELECT CAST('2024-1-2' AS DATE), CAST('2024-01-01 23:59:59.9' AS DATETIME), CAST('2024-13-01' AS DATETIME), CAST('x' AS DATE), CAST(240101 AS DATE), CAST(20240101120000 AS DATETIME), CAST('-12:30:15.25' AS TIME(1)), CAST('838:59:59' AS TIME), CAST(NULL AS DATETIME)",
			"2024-01-02|2024-01-02 00:00:00|<nil>|<nil>|2024-01-01|2024-01-01 12:00:00|-12:30:15.3|838:59:59|<nil>"},
		// Date functions read a number of 6/8/12/14 digits as a MySQL
		// date number, not Unix seconds.
		{"SELECT DATE_ADD(20240101, INTERVAL 1 DAY), DATE(20240229), YEAR(20231231), DATEDIFF(20240301, 20240201), DATE_FORMAT(20240101120000, '%Y-%m-%d %H'), DAYOFWEEK(240101), LAST_DAY(20240210)",
			"2024-01-02|2024-02-29|2023|29|2024-01-01 12|2|2024-02-29"},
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
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
