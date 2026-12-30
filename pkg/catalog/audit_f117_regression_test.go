package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF117(t *testing.T) {
	check := func(i int) (bool, string) {
		refs := []string{"#/definitions/x", "#%2Fdefinitions%2Fx", "#/definitions/a%20b", "#%2Fdefinitions%2Fa~1b"}
		schema := `{"definitions":{"x":{"type":"integer"},"a b":{"type":"integer"},"a/b":{"type":"integer"}},"$ref":"` + refs[i] + `"}`
		got, e := jsonSchemaValidHandler([]interface{}{schema, `"wrong"`})
		if e != nil {
			t.Fatal(e)
		}
		return got == false, fmt.Sprint(got)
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
