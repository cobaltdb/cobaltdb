package cache

import (
	"fmt"
	"testing"
)

func TestRegressionF41(t *testing.T) {
	for i := 0; i < 4; i++ {
		c := New(nil)
		bytesValue := []byte{1}
		intsValue := []int{1}
		var value any = bytesValue
		if i > 0 {
			value = intsValue
		}
		if i == 2 {
			value = []any{value}
		}
		if i == 3 {
			value = map[string]any{"v": value}
		}
		c.Set("SELECT v", nil, []string{"v"}, [][]any{{value}}, nil)
		release, done := make(chan struct{}), make(chan struct{})
		go func() {
			<-release
			if i == 0 {
				bytesValue[0] = 9
			} else {
				intsValue[0] = 9
			}
			close(done)
		}()
		close(release)
		<-done
		e, hit := c.Get("SELECT v", nil)
		c.Close()
		safe := !hit
		if hit {
			if i == 0 {
				safe = e.Rows[0][0].([]byte)[0] == 1
			} else {
				v := e.Rows[0][0]
				if i == 2 {
					v = v.([]any)[0]
				}
				if i == 3 {
					v = v.(map[string]any)["v"]
				}
				safe = v.([]int)[0] == 1
			}
		}
		if i == 0 && !hit {
			t.Fatal("control setup miss")
		}
		fmt.Println("EXPECTED:", true, "ACTUAL:", safe)
		if !safe {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
