package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF48(t *testing.T) {
	checks := map[string]func(string) bool{
		"exact":      func(s string) bool { _, e := unmarshalJSONExact(s); return e == nil },
		"doc":        func(s string) bool { _, ok, e := jsonDoc("JSON_CONTAINS", []any{s}, 0); return e == nil && ok },
		"docNumbers": func(s string) bool { _, ok, e := jsonDocNumbers("JSON_SET", []any{s}, 0); return e == nil && ok },
		"schema": func(s string) bool {
			_, ok, e := jsonSchemaValidate("JSON_SCHEMA_VALID", []any{"{}", s})
			return e == nil && ok
		},
		"storageSize": func(s string) bool { _, e := jsonStorageSizeHandler([]any{s}); return e == nil },
	}
	failed := false
	for name, check := range checks {
		if !check("1") {
			t.Fatal(name, "control failed")
		}
		for _, input := range []string{"1]", "1}", "{}]", "[]}", "1 2"} {
			got := check(input)
			fmt.Println(name, input, "EXPECTED:", false, "ACTUAL:", got)
			if got {
				failed = true
			}
		}
	}
	if failed {
		t.Fatal("PROBLEM CONFIRMED")
	}
	fmt.Println("FIX VERIFIED")
}
