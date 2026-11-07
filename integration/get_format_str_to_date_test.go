package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// GET_FORMAT(DATE, 'EUR') failed to parse (the type keyword was read as
// a column), and STR_TO_DATE did not know %r (hh:mm:ss AM|PM), returning
// NULL. Expected values are MySQL 8.4's.
func TestGetFormatAndStrToDateR(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT GET_FORMAT(DATE, 'EUR')":                             "%d.%m.%Y",
		"SELECT GET_FORMAT(DATETIME, 'USA')":                         "%Y-%m-%d %H.%i.%s",
		"SELECT GET_FORMAT(TIMESTAMP, 'iso')":                        "%Y-%m-%d %H:%i:%s",
		"SELECT GET_FORMAT(TIME, 'USA')":                             "%h:%i:%s %p",
		"SELECT GET_FORMAT(DATE, 'xx')":                              "<nil>",
		"SELECT DATE_FORMAT('2024-02-10', GET_FORMAT(DATE, 'USA'))":  "02.10.2024",
		"SELECT STR_TO_DATE('2024-02-10 5:06:07 PM', '%Y-%m-%d %r')": "2024-02-10 17:06:07",
		"SELECT STR_TO_DATE('12:00:01 AM', '%r')":                    "00:00:01",
		"SELECT STR_TO_DATE('11:30:00PM', '%r')":                     "23:30:00",
		"SELECT STR_TO_DATE('x%r', 'x%%r')":                          "<nil>",
	} {
		var got interface{}
		if err := db.QueryRow(ctx, q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		if fmt.Sprint(got) != want {
			t.Errorf("%s = %v, want %s", q, got, want)
		}
	}
}
