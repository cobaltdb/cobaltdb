package engine

import (
	"context"
	"testing"
)

// A TIME column compared with a date ('2024-01-01') compares as text, as
// MySQL does, while a BETWEEN bound and CAST/TIME() read the date's
// leading number (00:20:24); digits whose hours pass the range clip to
// 838:59:59 and junk after a time is dropped.
func TestTimeColumnAgainstDateText(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE tt (id INT PRIMARY KEY, tm TIME)",
		"INSERT INTO tt VALUES (1, '10:30:00'), (2, '-01:00:00'), (3, '838:59:59'), (4, '00:00:00')")
	for q, want := range map[string]string{
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM tt WHERE tm < '2024-01-01'":                      "1,2,4",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM tt WHERE tm <> '2024-01-01'":                     "1,2,3,4",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM tt WHERE tm = '2024-01-01'":                      "<nil>",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM tt WHERE tm BETWEEN '00:00:00' AND '2024-01-01'": "4",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM tt WHERE tm = '2024-01-01 10:30:00'":             "1",
		"SELECT CAST('2024-01-01' AS TIME), TIME('2024-01-01'), CAST('-2024-01-01' AS TIME)":       "00:20:24,00:20:24,-00:20:24",
		"SELECT CAST('10:30:00x' AS TIME), CAST('1030x' AS TIME), CAST('20240101' AS TIME)":        "10:30:00,00:10:30,838:59:59",
		"SELECT TIME('20240101'), HOUR('20240101'), HOUR('839:00:00'), CAST('9999999' AS TIME)":    "838:59:59,838,838,<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %s, want %s", q, got, want)
		}
	}
}
