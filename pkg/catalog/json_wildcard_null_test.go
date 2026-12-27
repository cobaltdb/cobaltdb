package catalog

import (
	"encoding/json"
	"testing"
)

// TestJSONWildcardKeepsNulls pins MySQL's wildcard and range matches
// listing the JSON nulls they reach ($.* of {"d": null} is [null]); only
// paths that reach nothing add nothing.
func TestJSONWildcardKeepsNulls(t *testing.T) {
	for _, tc := range []struct{ doc, path, want string }{
		{`{"a":1,"d":null}`, "$.*", `[1,null]`},
		{`[{"a":null},{"b":1},{"a":2}]`, "$[*].a", `[null,2]`},
		{`{"x":{"d":null},"d":null}`, "$**.d", `[null,null]`},
		{`[null,1,null]`, "$[0 to 1]", `[null,1]`},
		{`{"a":{"b":null}}`, "$.*.b", `[null]`},
		{`{"a":null}`, "$.*.z", `null`},
	} {
		var doc interface{}
		if err := json.Unmarshal([]byte(tc.doc), &doc); err != nil {
			t.Fatal(err)
		}
		jp, err := ParseJSONPath(tc.path)
		if err != nil {
			t.Fatal(err)
		}
		got, err := jp.Get(doc)
		if err != nil {
			t.Fatalf("%s %s: %v", tc.doc, tc.path, err)
		}
		b, _ := json.Marshal(got)
		if string(b) != tc.want {
			t.Errorf("%s %s: %s, want %s", tc.doc, tc.path, b, tc.want)
		}
	}
}
