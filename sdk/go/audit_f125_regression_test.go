package cobaltdb

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
)

func TestRegressionF125(t *testing.T) {
	check := func(i int) (bool, string) {
		raw, e := (&Driver{}).OpenConnector(":memory:")
		if e != nil {
			t.Fatal(e)
		}
		c := raw.(*connector)
		pool := sql.OpenDB(c)
		defer pool.Close()
		active, e := pool.Conn(context.Background())
		if e != nil {
			t.Fatal(e)
		}
		defer active.Close()
		started, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			done <- active.Raw(func(v interface{}) error {
				close(started)
				<-release
				_, e := v.(*conn).ExecContext(context.Background(), "CREATE TABLE held_ref (id INTEGER)", nil)
				return e
			})
		}()
		<-started
		if i > 0 {
			if e := pool.Close(); e != nil {
				t.Fatal(e)
			}
		}
		close(release)
		e = <-done
		if i == 2 {
			if e2 := active.Close(); e2 != nil {
				t.Fatal(e2)
			}
			c.mu.Lock()
			freed := c.shared == nil
			c.mu.Unlock()
			return e == nil && freed, fmt.Sprintf("query %v released %v", e, freed)
		}
		if i == 3 {
			_, e2 := c.Connect(context.Background())
			return e == nil && e2 != nil, fmt.Sprintf("active %v new %v", e, e2)
		}
		return e == nil, fmt.Sprint(e)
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
