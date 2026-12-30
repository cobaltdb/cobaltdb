package wire

import (
	"fmt"
	"reflect"
	"testing"
)

func TestRegressionF119(t *testing.T) {
	check := func(i int) (bool, string) {
		var input []interface{}
		var want interface{}
		switch i {
		case 0:
			input = []interface{}{"v", []interface{}{"v"}}
			want = []interface{}{"v", []interface{}{"v"}}
		case 1:
			input = make([]interface{}, 2)
			input[0] = "v"
			input[1] = input[:1]
			want = []interface{}{"v", []interface{}{"v"}}
		case 2:
			input = make([]interface{}, 1)
			input[0] = input
			want = []interface{}{nil}
		case 3:
			m := map[string]interface{}{}
			m["self"] = m
			input = []interface{}{m}
			want = []interface{}{map[string]interface{}{"self": nil}}
		}
		got := NewQueryMessage("q", input).Params[0]
		return reflect.DeepEqual(got, want), fmt.Sprintf("want %#v got %#v", want, got)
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
