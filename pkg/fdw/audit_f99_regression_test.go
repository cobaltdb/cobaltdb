package fdw

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestRegressionF99(t *testing.T) {
	check := func(i int) (string, string) {
		header, column := "v", "v"
		if i == 1 {
			header = "V"
		}
		if i == 2 {
			column = "V"
		}
		if i == 3 {
			header = "Value"
			column = "vALue"
		}
		p := filepath.Join(t.TempDir(), "d.csv")
		if e := os.WriteFile(p, []byte(header+"\n7\n"), 0600); e != nil {
			t.Fatal(e)
		}
		w := &CSVWrapper{}
		if e := w.Open(map[string]string{"file": p}); e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		c, e := w.OpenScan("t", ScanOptions{Columns: []string{column}})
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		row, e := c.Next()
		if e != nil {
			t.Fatal(e)
		}
		return fmt.Sprint(row[0]), "7"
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
