package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF118(t *testing.T) {
	check := func(i int) (bool, string) {
		schemas := []string{`{"maxLength":10}`, `{"maxLength":9223372036854775808}`, `{"minLength":9223372036854775808}`, `{"maxItems":9223372036854775808}`, `{"minProperties":9223372036854775808}`}
		docs := []string{`"a"`, `"a"`, `"a"`, `[1]`, `{}`}
		wants := []bool{true, true, false, true, false}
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
