package engine

import (
	"context"
	"strings"
	"testing"
)

// GTID_SUBSET and GTID_SUBTRACT parse and write GTID sets as MySQL 8.4
// does (whitespace, tags, empty and '+' intervals, ",\n" between UUIDs);
// WAIT_FOR_EXECUTED_GTID_SET and SOURCE_POS_WAIT answer as a server with
// GTID_MODE = OFF that is no replica.
func TestGTIDSetFunctions(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	const u = "3E11FA47-71CA-11E1-9E33-C80AA9429562"
	check("SELECT GTID_SUBTRACT('"+u+":1-10:15-20,4e11fa47-71ca-11e1-9e33-c80aa9429562:5', '"+u+":3-16')",
		"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-2:17-20,\n4e11fa47-71ca-11e1-9e33-c80aa9429562:5")
	check("SELECT GTID_SUBTRACT('"+u+":my_tag_9:1,"+u+":Aa:2:4-6, ,', ''), GTID_SUBTRACT(' "+u+" : +7 - +9 :1-:5-1', '')",
		"3e11fa47-71ca-11e1-9e33-c80aa9429562:aa:2:4-6:my_tag_9:1,3e11fa47-71ca-11e1-9e33-c80aa9429562:7-9")
	check("SELECT GTID_SUBSET('"+u+":1-4', '"+u+":1-5'), GTID_SUBSET('"+u+":t:1', '"+u+":1'), GTID_SUBSET('', ''), GTID_SUBSET(NULL, '') IS NULL",
		"1,0,1,true")
	check("SELECT SOURCE_POS_WAIT('a', 1) IS NULL, MASTER_POS_WAIT('a', 1, 2) IS NULL", "true,true")
	for q, want := range map[string]string{
		"SELECT GTID_SUBTRACT('" + u + ":0', '')":                        "Malformed GTID set specification '" + u + ":0'.",
		"SELECT GTID_SUBTRACT('3E11FA4771CA11E19E33C80AA9429562:1', '')": "Malformed GTID set specification",
		"SELECT GTID_SUBTRACT('" + u + ":9223372036854775807', '')":      "Malformed GTID set specification",
		"SELECT WAIT_FOR_EXECUTED_GTID_SET('" + u + ":1')":               "Cannot use WAIT_FOR_EXECUTED_GTID_SET when GTID_MODE = OFF.",
		"SELECT WAIT_FOR_EXECUTED_GTID_SET('" + u + ":1', -1)":           "Incorrect arguments to WAIT_FOR_EXECUTED_GTID_SET.",
		"SELECT WAIT_FOR_EXECUTED_GTID_SET(NULL)":                        "Malformed GTID set specification 'NULL'.",
	} {
		if _, err := db.Query(context.Background(), q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", q, err, want)
		}
	}
}
