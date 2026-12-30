package catalog

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestRegressionF111(t *testing.T) {
	check := func(i int) (string, string) {
		number := []string{"7", "9007199254740993", "18446744073709551615", "1.234567890123456789"}[i]
		doc := "{\"n\":" + number + ",\"drop\":0}"
		good := true
		for _, op := range []string{"minify", "pretty", "set", "remove", "merge"} {
			var out string
			var e error
			switch op {
			case "minify":
				out, e = JSONMinify(doc)
			case "pretty":
				out, e = JSONPretty(doc)
			case "set":
				out, e = JSONSet(doc, "$.added", "true")
			case "remove":
				out, e = JSONRemove(doc, "$.drop")
			case "merge":
				out, e = JSONMerge(doc, "{\"added\":true}")
			}
			if e != nil {
				t.Fatal(e)
			}
			dec := json.NewDecoder(strings.NewReader(out))
			dec.UseNumber()
			var parsed map[string]interface{}
			if e := dec.Decode(&parsed); e != nil {
				t.Fatal(e)
			}
			actual := fmt.Sprint(parsed["n"])
			fmt.Println(op, "EXPECTED:", number, "ACTUAL:", actual)
			good = good && actual == number
		}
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
