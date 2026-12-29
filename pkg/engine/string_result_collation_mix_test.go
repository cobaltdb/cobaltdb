package engine

import "testing"

// TestStringResultCollationMix: string functions aggregate their
// arguments' collations as MySQL's agg_arg_charsets_for_string_result
// does, so a constant the winning character set cannot hold is 1267/1270
// (numbers and NULL take part as NUMERIC latin1 and IGNORABLE binary),
// and a literal converted to a CONVERT(x USING cs) subject that cannot
// hold it is 3854.
func TestStringResultCollationMix(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	queryFails(t, db, ctx, map[string]string{
		"SELECT CONCAT(CONVERT('a' USING latin1), '💡')":                  "Illegal mix of collations (latin1_swedish_ci,IMPLICIT) and (utf8mb4_0900_ai_ci,COERCIBLE) for operation 'concat'",
		"SELECT CONCAT(CONVERT('a' USING latin1), 1, '💡')":               "(latin1_swedish_ci,IMPLICIT), (latin1_swedish_ci,NUMERIC), (utf8mb4_0900_ai_ci,COERCIBLE) for operation 'concat'",
		"SELECT CONCAT(CONVERT('a' USING latin1), NULL, '💡')":            "(binary,IGNORABLE)",
		"SELECT CONCAT_WS(',', CONVERT('a' USING latin1), '💡')":          "for operation 'concat_ws'",
		"SELECT EXPORT_SET(5, CONVERT('a' USING latin1), '💡')":           "for operation 'export_set'",
		"SELECT IF(1, CONVERT('a' USING latin1), '💡')":                   "for operation 'if'",
		"SELECT CASE WHEN 1 THEN CONVERT('a' USING latin1) ELSE '💡' END": "for operation 'case'",
		"SELECT COALESCE(CONVERT('a' USING latin1), '💡')":                "for operation 'coalesce'",
		"SELECT LEAST(CONVERT('a' USING latin1), '💡', 'x')":              "for operation 'least'",
		"SELECT CHAR_LENGTH(CONCAT(CONVERT('a' USING ascii), 'é'))":      "(ascii_general_ci,IMPLICIT)",
		"SELECT REPLACE(CONVERT('abc' USING latin1), 'b', '💡')":          `Cannot convert string '\xF0\x9F\x92\xA1' from utf8mb4 to latin1`,
		"SELECT HEX(EXPORT_SET(1, CAST('a' AS CHAR), 0xFF, ',', 2))":     `Cannot convert string '\xFF' from binary to utf8mb4`,
		"SELECT MAKE_SET(5, 0x61FF62, CAST(-2 AS CHAR(2)))":              `Cannot convert string 'a\xFFb' from binary to utf8mb4`,
		"SELECT ELT(1, 0x61FF62, CAST('a' AS CHAR))":                     `Cannot convert string 'a\xFFb' from binary to utf8mb4`,
		"SELECT LPAD(CONVERT('abc' USING latin1), 5, '💡')":               "from utf8mb4 to latin1",
	})
	for q, want := range map[string]string{
		"SELECT CONCAT(CONVERT('a' USING latin1), 'é')":         "aé",
		"SELECT CONCAT(CONVERT('a' USING latin1), 1, 'x')":      "a1x",
		"SELECT IF(1, CONVERT('a' USING latin1), 'b')":          "a",
		"SELECT REPLACE(CONVERT('abc' USING latin1), 'b', 'é')": "aéc",
		"SELECT ELT(2, 0x61FF62, CAST('a' AS CHAR))":            "a",
		"SELECT CONCAT(1, '💡')":                                 "1💡",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
