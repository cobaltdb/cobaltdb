package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF115(t *testing.T) {
	check := func(i int) (bool, string) {
		schemas := []string{`{"multipleOf":0.1}`, `{"multipleOf":0.1}`, `{"maximum":9007199254740992}`, `{"minimum":9007199254740993}`, `{"minimum":7,"exclusiveMinimum":true}`, `{"multipleOf":0.1}`}
		docs := []string{"0.2", "0.3", "9007199254740993", "9007199254740992", "7", "0.31"}
		wants := []bool{true, true, false, false, false, false}
		got, e := jsonSchemaValidHandler([]interface{}{schemas[i], docs[i]})
		if e != nil {
			t.Fatal(e)
		}
		return got == wants[i], fmt.Sprintf("want %v got %v", wants[i], got)
	}
	for i := 0; i < 6; i++ {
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
