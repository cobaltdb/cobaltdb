package engine

import "testing"

// TestReportedCharsetCollation: COLLATION() and CHARSET() report the
// character set an expression names (CONVERT USING, CAST ... CHARACTER
// SET, introducers, COLLATE), which storage keeps as utf8mb4, as MySQL
// 8.4 reports it.
func TestReportedCharsetCollation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT COLLATION(CONVERT('a' USING latin1))":               "latin1_swedish_ci",
		"SELECT CHARSET(CONVERT('a' USING latin1))":                 "latin1",
		"SELECT CHARSET(UPPER(CONVERT('a' USING latin1)))":          "latin1",
		"SELECT COLLATION(CONCAT(CONVERT('a' USING latin1), 'b'))":  "latin1_swedish_ci",
		"SELECT COLLATION(_latin1'a' COLLATE latin1_bin)":           "latin1_bin",
		"SELECT COLLATION(_utf8mb3'a')":                             "utf8mb3_general_ci",
		"SELECT COLLATION(CAST('a' AS CHAR CHARACTER SET utf8mb3))": "utf8mb3_general_ci",
		"SELECT COLLATION(CONVERT('a' USING ucs2))":                 "ucs2_general_ci",
		"SELECT CHARSET(CONVERT('a' USING ascii))":                  "ascii",
		"SELECT COLLATION(CONVERT('a' USING binary))":               "binary",
		"SELECT COLLATION(CONVERT('a' USING utf8mb4))":              "utf8mb4_0900_ai_ci",
		"SELECT HEX(CONVERT('\u00e7' USING binary))":                "C3A7",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
