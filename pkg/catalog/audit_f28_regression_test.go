package catalog

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func TestRegressionF28(t *testing.T) {
	for i, c := range []struct{ doc, path, want string }{{"{\"name\":{\"x\":1,\"keep\":2}}", "$.name.x", "{\"name\":{\"keep\":2}}"}, {"{\"first-name\":{\"x\":1,\"keep\":2}}", "$.\"first-name\".x", "{\"first-name\":{\"keep\":2}}"}, {"{\"42\":{\"x\":1}}", "$.\"42\".x", "{\"42\":{}}"}, {"{\"a:b\":{\"x\":1}}", "$.\"a:b\".x", "{\"a:b\":{}}"}} {
		doc, path := c.doc, c.path
		got, err := jsonRemoveHandler([]any{doc, path})
		fmt.Println("EXPECTED:", c.want, "ACTUAL:", got, "ERROR:", err)
		var want, actual any
		if e := json.Unmarshal([]byte(c.want), &want); e != nil {
			t.Fatal(e)
		}
		if err == nil {
			if e := json.Unmarshal([]byte(got.(string)), &actual); e != nil {
				t.Fatal(e)
			}
		}
		if err != nil || !reflect.DeepEqual(want, actual) {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
