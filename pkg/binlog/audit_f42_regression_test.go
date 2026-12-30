package binlog

import (
	"fmt"
	"os"
	"testing"
)

func TestRegressionF42(t *testing.T) {
	check := func(i int) (string, string) {
		uuid := []string{"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "bad", "zzzzzzzz-bbbb-cccc-dddd-eeeeeeeeeeee", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeee"}[i]
		dir := t.TempDir() + "/log"
		w, e := OpenWriter(Config{Dir: dir, ServerUUID: uuid})
		if i == 0 {
			if e != nil {
				t.Fatal(e)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			return "true", "true"
		}
		if w != nil {
			w.Close()
		}
		_, statErr := os.Stat(dir)
		return fmt.Sprint(e != nil && os.IsNotExist(statErr)), "true"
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
