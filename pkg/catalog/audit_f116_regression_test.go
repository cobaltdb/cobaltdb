package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF116(t *testing.T) {
	check := func(i int) (bool, string) {
		schemas := []string{`{"enum":[1]}`, `{"enum":[9007199254740992]}`, `{"uniqueItems":true}`, `{"enum":[0]}`, `{"enum":[{"n":1.0}]}`}
		docs := []string{"1.0", "9007199254740993", "[9007199254740992,9007199254740993]", "-0", `{"n":1e0}`}
		wants := []bool{true, false, true, true, true}
		got, e := jsonSchemaValidHandler([]interface{}{schemas[i], docs[i]})
		if e != nil {
			t.Fatal(e)
		}
		return got == wants[i], fmt.Sprintf("want %v got %v", wants[i], got)
	}
	for i := 0; i < 5; i++ {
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
