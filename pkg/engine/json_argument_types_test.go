package engine

import (
	"strings"
	"testing"
)

// MySQL sessions refuse the argument types MySQL's JSON functions do not
// take: a number or date document (3146), JSON_QUOTE of a non-string and
// JSON_UNQUOTE of a number (3064).
func TestJSONArgumentTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT JSON_LENGTH(1)":                 "Invalid data type for JSON data in argument 1 to function json_length; a JSON string or JSON type is required.",
		"SELECT JSON_CONTAINS('[1]', 1)":        "Invalid data type for JSON data in argument 2 to function json_contains",
		"SELECT JSON_LENGTH(NOW())":             "Invalid data type for JSON data in argument 1 to function json_length",
		"SELECT 1 MEMBER OF (1)":                "argument 2 to function member of",
		"SELECT JSON_QUOTE(1)":                  "Incorrect type for argument 1 in function json_quote.",
		"SELECT JSON_QUOTE(CAST('1' AS JSON))":  "Incorrect type for argument 1 in function json_quote.",
		"SELECT JSON_UNQUOTE(1)":                "Incorrect type for argument 1 in function json_unquote.",
		"SELECT JSON_LENGTH(0x5b5d)":            "CHARACTER SET 'binary'",
		"SELECT JSON_LENGTH(CONCAT('[1', ']'))": "",
		"SELECT JSON_QUOTE(CONCAT(1))":          "",
		"SELECT JSON_SET('{}', '$.a', 1)":       "",
	} {
		_, err := db.Query(ctx, q)
		switch {
		case want == "" && err != nil:
			t.Errorf("%s: %v", q, err)
		case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
			t.Errorf("%s: err = %v, want %q", q, err, want)
		}
	}
}
