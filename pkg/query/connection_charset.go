package query

import "strings"

// MySQL gives the results of its formatting and hashing functions the
// connection's character set and collation whatever their arguments are
// (Item_str_ascii_func and friends, coercibility 4): HEX(b) of a
// utf8mb4_bin column is utf8mb4_general_ci under go-sql-driver's
// connection, so HEX(b) = LOWER(HEX(b)) and MD5(x) = 'ABC...' compare
// case-insensitively. They were byte-wise.

// connectionCharsetFunctions return a string in the connection's
// collation whatever their arguments are.
var connectionCharsetFunctions = map[string]bool{
	"MD5": true, "SHA": true, "SHA1": true, "SHA2": true, "TO_BASE64": true, "HEX": true,
	"CONV": true, "BIN": true, "OCT": true, "FORMAT": true, "DATE_FORMAT": true,
	"TIME_FORMAT": true, "MONTHNAME": true, "DAYNAME": true, "INET_NTOA": true,
	"INET6_NTOA": true, "BIN_TO_UUID": true, "GET_FORMAT": true,
}

// ConnectionCharsetFunction reports whether the call returns a string in
// the connection's collation whatever its arguments are (FROM_UNIXTIME
// only with a format).
func ConnectionCharsetFunction(fc *FunctionCall) bool {
	name := strings.ToUpper(fc.Name)
	if name == "FROM_UNIXTIME" {
		return len(fc.Args) == 2
	}
	return connectionCharsetFunctions[name]
}

// IsCharCast reports CAST(x AS CHAR | VARCHAR | NCHAR), whose result has
// the connection's collation.
func IsCharCast(e Expression) bool {
	c, ok := e.(*CastExpr)
	if !ok || c.Array {
		return false
	}
	switch strings.ToUpper(c.TypeName) {
	case "CHAR", "VARCHAR", "NCHAR":
		return true
	}
	return false
}
