package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestRegressionF124(t *testing.T) {
	check := func(i int) (bool, string) {
		l := &namedLocks{}
		s := NewSession()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if i == 2 {
			if ok, e := l.acquire(ctx, s, "n", 0); !ok || e != nil {
				t.Fatal(e)
			}
		}
		if i == 3 {
			if ok, e := l.acquire(ctx, NewSession(), "n", 0); !ok || e != nil {
				t.Fatal(e)
			}
		}
		if i > 0 {
			cancel()
		}
		ok, e := l.acquire(ctx, s, "n", 0)
		if i == 0 {
			return ok && e == nil, fmt.Sprintf("acquired %v error %v", ok, e)
		}
		return !ok && errors.Is(e, context.Canceled), fmt.Sprintf("acquired %v error %v", ok, e)
	}
	for i := 0; i < 4; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
