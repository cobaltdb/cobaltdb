package engine

import (
	"context"
	"strings"
	"testing"
)

// Date functions read text made of digits as MySQL's str_to_datetime
// does, by part widths ('12121' is 2012-12-01, '121' no date), while a
// number stays a date number (121 is 2000-01-21).
func TestDigitTextDatesInFunctions(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT DATE('12121'), DATE('121'), DATE(121)":                           "2012-12-01,<nil>,2000-01-21",
		"SELECT CAST('1212121' AS DATETIME), CAST('12121' AS DATE)":              "2012-12-12 01:00:00,2012-12-01",
		"SELECT DATE_ADD('12121', INTERVAL 1 DAY), YEAR('12121')":                "2012-12-02,2012",
		"SELECT TIMESTAMP('12121'), DATE('1212121212121'), DATE('12121.5')":      "2012-12-01 00:00:00,2012-12-12,2012-12-01",
		"SELECT DATE('12001'), DATE(' 12121'), DATEDIFF('20240105', '20240101')": "<nil>,2012-12-01,4",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %s, want %s", q, got, want)
		}
	}
}

// Over the MySQL protocol a DATE, DATETIME or TIMESTAMP column compared
// with a string literal that is no value of its type fails the statement
// (1525), as MySQL 8.4 does; digit text, leading spaces and a delimited
// date followed by junk are converted as MySQL converts them. BETWEEN,
// IN lists and TIME columns are not checked, nor are embedded sessions.
func TestTemporalColumnComparedWithBadString(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t (id INT PRIMARY KEY, d DATE, dt DATETIME, tm TIME)",
		"INSERT INTO t VALUES (1, '2012-12-01', '2012-12-01 10:00:00', '10:00:00'), (2, '2000-01-21', '2000-01-21 00:00:00', '11:00:00')")
	for q, want := range map[string]string{
		"SELECT id FROM t WHERE d = '12121'":                                  "1",
		"SELECT id FROM t WHERE d = ' 2012-12-01'":                            "1",
		"SELECT id FROM t WHERE d = '2012-12-01 junk'":                        "1",
		"SELECT id FROM t WHERE dt = '2012-12-01 10'":                         "1",
		"SELECT id FROM t WHERE d BETWEEN 'abc' AND '2030-01-01' ORDER BY id": "1 2",
		"SELECT id FROM t WHERE d IN ('121', '2000-01-21')":                   "2",
		"SELECT id FROM t WHERE tm = 'abc'":                                   "",
		"SELECT id FROM t WHERE d = 0x323031322D31322D3031":                   "1",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT id FROM t WHERE d = 'abc'":             "Incorrect DATE value: 'abc'",
		"SELECT id FROM t WHERE 'abc' < d":             "Incorrect DATE value: 'abc'",
		"SELECT id FROM t WHERE d = '121'":             "Incorrect DATE value: '121'",
		"SELECT id FROM t WHERE d = '2012-02-30'":      "Incorrect DATE value: '2012-02-30'",
		"SELECT id FROM t WHERE d = ''":                "Incorrect DATE value: ''",
		"SELECT id FROM t WHERE d = '0000-00-00'":      "Incorrect DATE value: '0000-00-00'",
		"SELECT id FROM t WHERE dt <> '12121x'":        "Incorrect DATETIME value: '12121x'",
		"SELECT d = 'abc' FROM t":                      "Incorrect DATE value: 'abc'",
		"SELECT id FROM t WHERE d > CONCAT('ab', 'c')": "Incorrect DATE value: 'abc'",
		// Hex literals are their bytes, alone or inside constants.
		"SELECT id FROM t WHERE d = 0x31":                "Incorrect DATE value: '1'",
		"SELECT d = CONCAT(0x31) FROM t":                 "Incorrect DATE value: '1'",
		"SELECT DATE('2024-01-01') = CONCAT_WS(0x41, 1)": "Incorrect DATE value: '1'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	embedded := WithSession(context.Background(), NewSession())
	if got := queryRowsText(t, db, embedded, "SELECT id FROM t WHERE d = 'abc'"); got != "" {
		t.Errorf("embedded session: got %q", got)
	}
}
