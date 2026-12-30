package metrics

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

func TestRegressionF34(t *testing.T) {
	check := func(i int) (string, string) {
		ms := []int64{1000, 9223372036855, -9223372036855, 9223372036854775807}[i]
		entry := SlowQueryEntry{SQL: "unchanged", Duration: time.Second}
		err := json.Unmarshal([]byte(fmt.Sprintf(`{"sql":"new","duration_ms":%d}`, ms)), &entry)
		if i == 0 {
			if err != nil {
				t.Fatal(err)
			}
			return fmt.Sprint(entry.Duration), fmt.Sprint(time.Second)
		}
		return fmt.Sprint(err != nil && entry.SQL == "unchanged"), "true"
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
