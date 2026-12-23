package engine

import "testing"

// ADDTIME/SUBTIME and TIME functions read date text without a time by
// its leading number, as MySQL's get_time does, while a DATE value is
// midnight: ADDTIME('2024-02-29', -1) is 00:20:23 but ADDTIME(CAST(
// '2024-02-29' AS DATE), 1) is 2024-02-29 00:00:01.
func TestAddTimeReadsDateTextAsTime(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT ADDTIME('2024-02-29', -1), SUBTIME('2024-02-29', 1), ADDTIME('2024/02/29', 1)":      "00:20:23,00:20:23,00:20:25",
		"SELECT ADDTIME(CAST('2024-02-29' AS DATE), 1), ADDTIME('2024-02-29 00:00:00', -1)":         "2024-02-29 00:00:01,2024-02-28 23:59:59",
		"SELECT TIME('2024/02/29'), TIME('2024-02-29x'), TIME('2024-02-29 10'), DATE('2024/02/29')": "00:20:24,00:20:24,10:00:00,2024-02-29",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
