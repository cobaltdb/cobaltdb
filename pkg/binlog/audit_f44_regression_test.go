package binlog

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRegressionF44(t *testing.T) {
	check := func(i int) (string, string) {
		canonical := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
		uuid := []string{canonical, strings.ReplaceAll(canonical, "-", ""), strings.ToUpper(canonical), strings.ToUpper(strings.ReplaceAll(canonical, "-", ""))}[i]
		w, e := OpenWriter(Config{Dir: t.TempDir(), ServerUUID: uuid})
		if e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		_, e = w.WriteQuery("db", "SELECT 1", time.Unix(1, 0))
		if e != nil {
			t.Fatal(e)
		}
		return w.ExecutedGTIDs(), canonical + ":1"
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
