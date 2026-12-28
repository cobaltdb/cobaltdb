package protocol

import "testing"

// A hex or _binary literal is a coercible binary string: next to a string
// of implicit derivation (a text column, CAST(x AS CHAR), a string
// function of one) the other's collation decides, as MySQL aggregates
// them. Such comparisons compared bytes and such results were binary
// strings (LEFT counted bytes, UPPER changed nothing).
func TestMySQLBinaryLiteralCoercibility(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	exec("CREATE TABLE cb (c VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, b VARBINARY(10))")
	exec("INSERT INTO cb VALUES ('St', 'St')")
	for q, want := range map[string]string{
		"SELECT CAST('St' AS CHAR) = 0x7374, 'St' = 0x7374, LOWER(CAST('ST' AS CHAR)) = 0x5354":                           "1|0|1",
		"SELECT CAST('St' AS CHAR) LIKE 0x7325, CAST('St' AS CHAR) IN (0x7374), STRCMP(CAST('St' AS CHAR), 0x7374)":       "1|1|0",
		"SELECT HEX(LEAST(CAST('St' AS CHAR), 0x61)), HEX(LEAST('St', 0x61)), COLLATION(LEAST(CAST('St' AS CHAR), 0x61))": "61|5374|utf8mb4_0900_ai_ci",
		"SELECT HEX(LEAST(CAST('St' AS CHAR), ELT(2, 'abc', 0x61FF62)))":                                                  "61FF62",
		"SELECT COLLATION(CONCAT(c, 0x41)), COLLATION(CONCAT(c, b)), COLLATION(CONCAT('a', 0x41)) FROM cb":                "utf8mb4_0900_ai_ci|binary|binary",
		"SELECT COLLATION(CONCAT(CAST('a' AS CHAR), _binary'x'))":                                                         "utf8mb4_0900_ai_ci",
		"SELECT HEX(LEFT(CONCAT(c, 0xC3A9), 3)), CHAR_LENGTH(CONCAT(c, 0xC3A9)), UPPER(CONCAT(c, 0x61)) FROM cb":          "5374C3A9|3|STA",
		"SELECT CONCAT(c, 0x41) LIKE 'sta', CONCAT(c, 0x41) = 'sta' FROM cb":                                              "1|1",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
