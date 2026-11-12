package protocol

import (
	"errors"
	"testing"
)

// DROP TRIGGER of a missing trigger is MySQL's 1360 "Trigger does not
// exist" (SQLSTATE HY000); it went out as 1105.
func TestMySQLErrorCodeMissingTrigger(t *testing.T) {
	err := errors.New("trigger inv_bu not found")
	code := mysqlErrorCode(err)
	if code != 1360 {
		t.Fatalf("code %d, want 1360", code)
	}
	if got := mysqlStandardMessage(code, err.Error(), "db"); got != "Trigger does not exist" {
		t.Fatalf("message %q", got)
	}
	if state := mysqlSQLState(1360); state != "HY000" {
		t.Fatalf("SQLSTATE %s", state)
	}
}

// Partition errors go out with MySQL's codes (they were 1105).
func TestMySQLErrorCodesForPartitions(t *testing.T) {
	for msg, code := range map[string]uint16{
		"Table has no partition for value 25":                                   1526,
		"MAXVALUE can only be used in last partition definition":                1481,
		"VALUES LESS THAN value must be strictly increasing for each partition": 1493,
		"Duplicate partition name p2":                                           1517,
		"Error in list of partitions to DROP":                                   1507,
		"Cannot remove all partitions, use DROP TABLE instead":                  1508,
		"Partition management on a not partitioned table is not possible":       1505,
	} {
		if got := mysqlErrorCode(errors.New(msg)); got != code {
			t.Errorf("%q: code %d, want %d", msg, got, code)
		}
	}
}
