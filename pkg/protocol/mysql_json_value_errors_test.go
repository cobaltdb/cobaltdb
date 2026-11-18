package protocol

import (
	"errors"
	"testing"
)

// TestJSONValueErrorCodes pins the codes of JSON_VALUE's ERROR ON ERROR
// (1690, which "out of range" mapped to 1264) and ERROR ON EMPTY (3966,
// SQLSTATE 22035; it was 1105).
func TestJSONValueErrorCodes(t *testing.T) {
	for msg, code := range map[string]uint16{
		"SIGNED value is out of range in 'json_value'":              1690,
		"No value was found by 'json_value' on the specified path.": 3966,
	} {
		if got, _ := mysqlErrorText(errors.New(msg), "d"); got != code {
			t.Errorf("%q -> %d, want %d", msg, got, code)
		}
	}
	if mysqlSQLStates[3966] != "22035" {
		t.Errorf("3966 SQLSTATE = %q", mysqlSQLStates[3966])
	}
}
