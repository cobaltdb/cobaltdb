package binlog

import (
	"fmt"
	"testing"
	"time"
)

func TestRegressionF47(t *testing.T) {
	a := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	b := "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
	for i, u := range []string{a, b, "BBBBBBBB-BBBB-CCCC-DDDD-EEEEEEEEEEEE", "bbbbbbbbbbbbccccddddeeeeeeeeeeee"} {
		dir := t.TempDir()
		w, e := OpenWriter(Config{Dir: dir, ServerUUID: a})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = w.WriteQuery("db", "CREATE TABLE t(id INT)", time.Unix(1, 0)); e != nil {
			t.Fatal(e)
		}
		if e = w.Close(); e != nil {
			t.Fatal(e)
		}
		w, e = OpenWriter(Config{Dir: dir, ServerUUID: u})
		if e != nil {
			t.Fatal(e)
		}
		got := w.ExecutedGTIDs()
		if e = w.Close(); e != nil {
			t.Fatal(e)
		}
		want := a + ":1"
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
