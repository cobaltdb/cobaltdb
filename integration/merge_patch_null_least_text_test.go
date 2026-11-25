package integration

import "testing"

// JSON_MERGE_PATCH follows MySQL 8.4's NULL rule: a NULL argument makes
// the result NULL until a later patch that is no object replaces it
// (JSON_MERGE_PATCH(NULL, '[1]') is [1]; every NULL used to give NULL).
// LEAST/GREATEST mixing strings and numbers compare as strings and return
// a string: HEX(LEAST('12', 0)) is '30' (it was '0', the number's hex).
func TestMergePatchNullsAndMixedLeast(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{`SELECT JSON_MERGE_PATCH(NULL, '[1]'), JSON_MERGE_PATCH(NULL, '{"a":1}'), JSON_MERGE_PATCH('[1]', NULL)`, "[1]|NULL|NULL"},
		{`SELECT JSON_MERGE_PATCH(NULL, '[1]', '{"b":2}'), JSON_MERGE_PATCH('{"a":1}', NULL, '[2]'), JSON_MERGE_PATCH(NULL, NULL, '3')`, `{"b": 2}|[2]|3`},
		{`SELECT JSON_MERGE_PATCH('{"a":1}', NULL, '{"b":2}'), JSON_MERGE_PATCH('{"a":1}', '{"b":2}')`, `NULL|{"a": 1, "b": 2}`},
		{"SELECT HEX(LEAST('12', 0)), HEX(GREATEST(1, '2')), GREATEST('10', 9), HEX(LEAST(1, 2))", "30|32|9|1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
