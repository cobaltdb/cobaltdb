package engine

import (
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"strconv"
	"testing"
)

func TestRegressionF76(t *testing.T) {
	check := func(i int) bool {
		var value any = "123.5"
		text := "123.5"
		switch i {
		case 1:
			value = []byte(text)
		case 2:
			text = "12345678901234567.89"
			value = query.Decimal(text)
		case 3:
			value = []byte("123")
			text = "123"
		case 4:
			value = query.Decimal("12345678901234567")
			text = "12345678901234567"
		}
		rows := NewRows([]string{"v"}, [][]any{{value}})
		defer rows.Close()
		if !rows.Next() {
			t.Fatal("setup")
		}
		if i == 3 {
			var dest int64
			err := rows.Scan(&dest)
			return err == nil && dest == 123
		}
		var dest float64
		err := rows.Scan(&dest)
		want, e := strconv.ParseFloat(text, 64)
		if e != nil {
			t.Fatal(e)
		}
		fmt.Println("SOURCE:", fmt.Sprintf("%T", value), "ERROR:", err)
		return err == nil && dest == want
	}
	failed := false
	for i := 0; i < 5; i++ {
		got := check(i)
		fmt.Println("EXPECTED:", true, "ACTUAL:", got)
		if !got {
			if i == 0 {
				t.Fatal("control failed")
			}
			failed = true
		}
	}
	if failed {
		t.Fatal("PROBLEM CONFIRMED")
	}
	fmt.Println("FIX VERIFIED")
}
