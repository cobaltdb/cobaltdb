package metrics

import (
	"fmt"
	"testing"
	"time"
)

func TestRegressionF107(t *testing.T) {
	check := func(i int) (string, string) {
		am := NewAlertManager()
		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		am.RegisterRule(&AlertRule{Name: "r", Description: "old", Condition: func() (bool, float64) { close(entered); <-release; return i != 3, 5 }})
		go func() { defer close(done); am.checkRules() }()
		<-entered
		replacementFiring := i == 3
		recovered := time.Unix(1, 0)
		if i > 0 {
			if i == 2 {
				am.UnregisterRule("r")
			}
			am.RegisterRule(&AlertRule{Name: "r", Description: "new", wasFiring: replacementFiring, lastRecovered: recovered, Condition: func() (bool, float64) { return false, 0 }})
		}
		close(release)
		<-done
		alerts := am.GetAlerts(10)
		want := 0
		if i == 0 {
			want = 1
		}
		good := len(alerts) == want
		if i > 0 {
			am.mu.RLock()
			r := am.rules["r"]
			good = good && r.wasFiring == replacementFiring && r.lastRecovered.Equal(recovered) && r.lastFired.IsZero()
			am.mu.RUnlock()
		}
		fmt.Println("EXPECTED: alert count", want, "ACTUAL:", len(alerts))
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
