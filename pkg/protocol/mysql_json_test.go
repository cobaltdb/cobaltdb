package protocol

import "testing"

// MySQL prints JSON with ", " and ": ", keys ordered by length then bytes,
// and only quotes, backslashes and control characters escaped.
func TestMySQLJSONText(t *testing.T) {
	for _, tc := range []struct {
		in   interface{}
		want string
	}{
		{`{"zz":1,"a":[1,2],"bb":{"y":true,"x":null}}`, `{"a": [1, 2], "bb": {"x": null, "y": true}, "zz": 1}`},
		{`[1, "a\nb", {"k": "v/w"}]`, `[1, "a\nb", {"k": "v/w"}]`},
		{`{"u":"ü","h":"<>&"}`, `{"h": "<>&", "u": "ü"}`},
		{"x", `"x"`}, // a JSON string value (JSON_EXTRACT of a string)
		{[]interface{}{int64(1), "a", nil, true}, `[1, "a", null, true]`},
		{map[string]interface{}{"b": 1.5, "a": "x"}, `{"a": "x", "b": 1.5}`},
		{`1.50`, `1.50`},
		{int64(3), `3`},
	} {
		if got, ok := mysqlJSONText(tc.in); !ok || got != tc.want {
			t.Errorf("%#v -> %q, %v; want %q", tc.in, got, ok, tc.want)
		}
	}
}
