package binlog

import (
	"fmt"
	"testing"
	"time"
)

func TestRegressionF39(t *testing.T) {
	for i := 0; i < 4; i++ {
		w, e := OpenWriter(Config{Dir: t.TempDir()})
		if e != nil {
			t.Fatal(e)
		}
		id := uint64(1)
		schema, table := "db", "t"
		cols := []ColumnSpec{{Type: ColumnTypeLongLong}}
		switch i {
		case 1:
			cols = []ColumnSpec{{Type: ColumnTypeVarchar}}
		case 2:
			cols = []ColumnSpec{{Type: ColumnTypeBlob}}
		case 3:
			cols = []ColumnSpec{{Type: ColumnTypeLongLong, Metadata: []byte{1}}}
		}
		start := w.CurrentPosition()
		_, e = w.WriteInsertRow(id, schema, table, cols, []any{nil}, 1, time.Unix(1, 0))
		end := w.CurrentPosition()
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got := e != nil && start == end
		want := true
		if i == 0 {
			got = e == nil && end > start
		}
		fmt.Println("EXPECTED:", want, "ACTUAL:", got, "ERROR:", e)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
