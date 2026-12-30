package cobaltdb

import (
	"context"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"testing"
)

func TestRegressionF91(t *testing.T) {
	check := func(i int) (string, string) {
		cfg := DefaultConfig()
		cfg.Database = ":memory:"
		cfg.CacheSize = 8
		cfg.WALEnabled = engine.BoolPtr(false)
		co := &connector{cfg: cfg, driver: &Driver{}}
		defer co.Close()
		ctx := context.Background()
		if i > 0 {
			cancelCtx, cancel := context.WithCancel(ctx)
			cancel()
			ctx = cancelCtx
		}
		var e error
		if i == 2 {
			c := &conn{}
			_, e = c.PrepareContext(ctx, "SELECT 1")
		} else {
			c, err := co.Connect(ctx)
			e = err
			if c != nil {
				defer c.Close()
			}
		}
		good := e == nil
		if i > 0 {
			good = errors.Is(e, context.Canceled)
		}
		if i == 3 {
			good = good && co.shared == nil && co.refs == 0
		}
		return fmt.Sprint(good), "true"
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
