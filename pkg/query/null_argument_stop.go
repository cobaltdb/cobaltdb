package query

import "strings"

// Many MySQL functions read their arguments left to right and return
// NULL at the first NULL one without reading the rest (CONCAT's val_str,
// LPAD's, DATE_FORMAT's ...), so an argument after it raises nothing:
// CONCAT(NULL_col, CAST('5z' AS SIGNED)) gives no 1292 warning, nor the
// error of a strict data change, and CONCAT(NULL_col, ~0 + 1) no 1690.
// Every argument was evaluated first. Others (ROUND, REPEAT, DATEDIFF,
// IN lists, DIV, + - * % ...) do read every argument, so the list is
// MySQL 8.4's, function by function.

// nullStopAll stands for every argument.
const nullStopAll = -1

// nullStopFunctions maps a function to the number of leading arguments
// a NULL among which ends its evaluation (nullStopAll: any argument).
var nullStopFunctions = map[string]int{
	"CONCAT": nullStopAll, "REPLACE": nullStopAll, "MAKETIME": nullStopAll,
	"CONV": nullStopAll, "EXPORT_SET": nullStopAll, "XOR": nullStopAll,
	"TIMESTAMPDIFF": 2,
	"CONCAT_WS":     1, "LPAD": 1, "RPAD": 1, "INSERT": 1, "SUBSTRING_INDEX": 1,
	"STRCMP": 1, "ATAN": 1, "ATAN2": 1, "LOG": 1, "INSTR": 1, "MAKE_SET": 1,
	"FIND_IN_SET": 1, "DATE_FORMAT": 1, "TIMEDIFF": 1, "ADDTIME": 1,
	"SUBTIME": 1, "PERIOD_ADD": 1, "PERIOD_DIFF": 1, "WEEK": 1, "YEARWEEK": 1,
	"FROM_UNIXTIME": 1, "AES_ENCRYPT": 1, "LEFT": 1, "RIGHT": 1, "SUBSTR": 1,
	"SUBSTRING": 1, "MID": 1, "SHA2": 1, "NULLIF": 1, "DATE_ADD": 1,
	"DATE_SUB": 1, "ADDDATE": 1, "SUBDATE": 1, "FIELD": 1, "ELT": 1,
	"GREATEST": nullStopAll, "LEAST": nullStopAll,
}

// nullStopCount is how many leading arguments of fn (called with n
// arguments) end its evaluation when one is NULL; 0 when none does.
func nullStopCount(fn string, n int) int {
	name := strings.ToUpper(fn)
	if name == "LOCATE" {
		if n == 3 {
			return 2 // LOCATE(substr, str, pos) reads pos only for two strings
		}
		return 0
	}
	k := nullStopFunctions[name]
	if k == nullStopAll || k > n {
		return n
	}
	return k
}

// jsonNullStops reports whether a NULL at argument i of the JSON
// function fn ends its evaluation, as MySQL's val_json returns at it:
// JSON_SET('[1]', NULL, x) never evaluates x, while a NULL value to set
// (JSON_SET(d, '$', NULL, ...)) or JSON_SEARCH's NULL search string or
// escape is read on. handled is false for other functions.
func jsonNullStops(fn string, i int) (stops, handled bool) {
	switch fn {
	case "JSON_SET", "JSON_INSERT", "JSON_REPLACE", "JSON_ARRAY_APPEND", "JSON_ARRAY_INSERT":
		return i == 0 || i%2 == 1, true // the document and the paths
	case "JSON_REMOVE", "JSON_EXTRACT", "JSON_KEYS", "JSON_LENGTH", "JSON_CONTAINS",
		"JSON_CONTAINS_PATH", "JSON_OVERLAPS", "JSON_MERGE_PRESERVE", "JSON_MERGE":
		return true, true
	case "JSON_SEARCH":
		return i < 2 || i >= 4, true // not the search string or escape
	case "JSON_SCHEMA_VALID", "JSON_SCHEMA_VALIDATION_REPORT", "MEMBER_OF":
		return i == 0, true
	}
	return false, false
}

// nullArgumentStops reports whether a NULL at argument i of fn (called
// with n arguments) ends its evaluation.
func nullArgumentStops(fn string, i, n int) bool {
	name := strings.ToUpper(fn)
	if stops, ok := jsonNullStops(name, i); ok {
		return stops
	}
	return i < nullStopCount(name, n)
}

// nullStopResult is fn's result when an argument stopped its evaluation:
// NULL, except FIELD's 0.
func nullStopResult(fn string) interface{} {
	if strings.EqualFold(fn, "FIELD") {
		return int64(0)
	}
	return nil
}

// isIntervalExpr reports an INTERVAL n unit operand (d + INTERVAL 1 DAY).
func isIntervalExpr(e Expression) bool {
	_, ok := e.(*IntervalExpr)
	return ok
}
