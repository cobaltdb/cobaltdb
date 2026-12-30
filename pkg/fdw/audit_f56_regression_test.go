package fdw_test

import (
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/fdw"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"io"
	"os"
	"testing"
)

func TestRegressionF56(t *testing.T) {
	for i, cell := range []string{"0", "0abc", "junk", " 0xyz"} {
		ev := catalog.NewEvalContext(nil, nil, nil, nil)
		v, e := ev.EvalBinaryExpr(cell, int64(0), query.TokenEq)
		if e != nil || v != true {
			t.Fatal("invalid oracle setup", v, e)
		}
		path := t.TempDir() + "/data.csv"
		if e = os.WriteFile(path, []byte("v\n"+cell+"\n"), 0600); e != nil {
			t.Fatal(e)
		}
		w := &fdw.CSVWrapper{}
		if e = w.Open(map[string]string{"file": path}); e != nil {
			t.Fatal(e)
		}
		c, e := w.OpenScan("t", fdw.ScanOptions{Predicates: []fdw.Predicate{{Column: "v", Operator: "=", Value: int64(0)}}})
		if e != nil {
			t.Fatal(e)
		}
		row, e := c.Next()
		c.Close()
		w.Close()
		if e != nil && e != io.EOF {
			t.Fatal(e)
		}
		got := e == nil && len(row) == 1 && row[0] == cell
		fmt.Println("EXPECTED:", true, "ACTUAL:", got)
		if !got {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
