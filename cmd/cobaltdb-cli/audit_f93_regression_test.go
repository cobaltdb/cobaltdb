package main

import (
	"fmt"
	"reflect"
	"testing"
)

func TestRegressionF93(t *testing.T) {
	check := func(i int) (string, string) {
		input := []string{"ZZZ", "SEL", ".mo", ".mode j", ".mode "}[i]
		var want []string
		switch i {
		case 1:
			want = []string{"ECT"}
		case 2:
			want = []string{"de"}
		case 3:
			want = []string{"son"}
		case 4:
			want = []string{"table", "csv", "json", "line"}
		}
		parts, n := (&cliCompleter{}).Do([]rune(input), len([]rune(input)))
		var got []string
		for _, p := range parts {
			got = append(got, string(p))
		}
		good := reflect.DeepEqual(got, want)
		if i == 4 {
			good = good && n == 0
		}
		return fmt.Sprint(good), "true"
	}
	for i := 0; i < 5; i++ {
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
