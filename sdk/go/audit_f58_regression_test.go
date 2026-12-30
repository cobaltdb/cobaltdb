package cobaltdb

import (
	"database/sql/driver"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"testing"
)

func TestRegressionF58(t *testing.T) {
	check := func(i int) (string, string) {
		value := []any{uint32(7), uint16(7), uint8(7), uint16(65535)}[i]
		rows := &driverRows{rows: engine.NewRows([]string{"v"}, [][]any{{value}})}
		defer rows.Close()
		dest := make([]driver.Value, 1)
		if e := rows.Next(dest); e != nil {
			t.Fatal(e)
		}
		want := int64(7)
		if i == 3 {
			want = 65535
		}
		return fmt.Sprintf("%T:%v", dest[0], dest[0]), fmt.Sprintf("%T:%v", want, want)
	}
	for i := 0; i < 4; i++ {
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
