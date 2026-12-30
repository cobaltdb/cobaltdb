package binlog

import (
	"fmt"
	"testing"
	"time"
)

func TestRegressionF89(t *testing.T) {
	check := func(i int) (string, string) {
		w, e := OpenWriter(Config{Dir: t.TempDir(), ServerID: 1, ServerUUID: "11111111-2222-3333-4444-555555555555"})
		if e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		pos := w.CurrentPosition()
		sec := int64(1)
		if i == 1 || i == 4 || i == 5 {
			sec = -1
		}
		if i == 2 {
			sec = 1 << 32
		}
		if i == 3 {
			sec = (1 << 32) - 1
		}
		ts := time.Unix(sec, 0)
		if i == 4 {
			_, e = w.WriteXID(1, ts)
		} else if i == 5 {
			_, e = w.WriteInsertRow(1, "db", "t", []ColumnSpec{{Type: ColumnTypeLong}}, []interface{}{int64(1)}, 1, ts)
		} else {
			_, e = w.WriteQuery("db", "SELECT 1", ts)
		}
		wantError := i == 1 || i == 2 || i == 4 || i == 5
		good := (e != nil) == wantError
		if wantError {
			good = good && w.CurrentPosition() == pos && w.ExecutedGTIDs() == ""
		}
		return fmt.Sprint(good), "true"
	}
	for i := 0; i < 6; i++ {
		got, want := check(i)
		fmt.Println("EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
