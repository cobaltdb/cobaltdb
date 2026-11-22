package protocol

import (
	"errors"
	"testing"
)

// Adding a column a table already has is MySQL's 1060 "Duplicate column
// name"; it was 1105, so Dolibarr's upgrade, which skips 1060 as already
// applied, failed.
func TestMySQLErrorCodeDuplicateColumn(t *testing.T) {
	err := errors.New("column block_if_negative already exists in table llx_c_holiday_types")
	code := mysqlErrorCode(err)
	if code != 1060 {
		t.Fatalf("code %d, want 1060", code)
	}
	if got := mysqlStandardMessage(code, err.Error(), "db"); got != "Duplicate column name 'block_if_negative'" {
		t.Fatalf("message %q", got)
	}
	if state := mysqlSQLState(1060); state != "42S21" {
		t.Fatalf("SQLSTATE %s", state)
	}
}

// Idempotent upgrade scripts (Dolibarr's) recognize "already done" steps by
// MySQL's error codes; each engine error here gets MySQL's code and text.
func TestMySQLErrorCodesForRepeatedSchemaChanges(t *testing.T) {
	for _, tc := range []struct {
		msg  string
		code uint16
		text string
	}{
		{"column modelpdf not found in table llx_hrm_evaluation", 1054, "Unknown column 'modelpdf' in 'llx_hrm_evaluation'"},
		{"column 'aa' does not exist in table 't'", 1054, "Unknown column 'aa' in 't'"}, // RENAME COLUMN
		{"Row 6 was cut by GROUP_CONCAT()", 1260, "Row 6 was cut by GROUP_CONCAT()"},
		{"Duplicate foreign key constraint name 'fk_x'", 1826, "Duplicate foreign key constraint name 'fk_x'"},
		{"Duplicate check constraint name 'c1'.", 3822, "Duplicate check constraint name 'c1'."},
		{"Can't DROP 'fk_y'; check that column/key exists", 1091, "Can't DROP 'fk_y'; check that column/key exists"},
		{"column 'type' not found in table 'llx_bookcal_availabilities'", 1072, "Key column 'type' doesn't exist in table"},
	} {
		err := errors.New(tc.msg)
		code := mysqlErrorCode(err)
		if code != tc.code {
			t.Errorf("%q: code %d, want %d", tc.msg, code, tc.code)
			continue
		}
		if got := mysqlStandardMessage(code, tc.msg, "db"); got != tc.text {
			t.Errorf("%q: message %q, want %q", tc.msg, got, tc.text)
		}
	}
}

// phpMyAdmin's status page reads Bytes_received/Bytes_sent and its plugin
// page information_schema.PLUGINS; its binary log page runs SHOW BINLOG
// EVENTS, which (with no binary log) returns no rows.
func TestStatusBytesCounters(t *testing.T) {
	s := &MySQLServer{}
	vars := s.statusVariables()
	for _, name := range []string{"Bytes_received", "Bytes_sent"} {
		if _, ok := vars[name]; !ok {
			t.Errorf("status variable %s missing", name)
		}
	}
}

// A FROM clause naming a table twice is MySQL's 1066, not a syntax error.
func TestMySQLErrorCodeNonUniqueTable(t *testing.T) {
	msg := "parse error: Not unique table/alias: 'u'"
	code := mysqlErrorCode(errors.New(msg))
	if code != 1066 {
		t.Fatalf("code %d, want 1066", code)
	}
	if got := mysqlStandardMessage(code, msg, "db"); got != "Not unique table/alias: 'u'" {
		t.Fatalf("message %q", got)
	}
	if state := mysqlSQLState(1066); state != "42000" {
		t.Fatalf("SQLSTATE %s", state)
	}
}

// ALTER TABLE ... MODIFY names the row whose value does not convert, as
// MySQL does; the messages said row 1 whatever the row.
func TestMySQLConversionErrorsNameTheRow(t *testing.T) {
	for _, tc := range []struct {
		msg  string
		code uint16
		text string
	}{
		{"column 'd': incorrect date value: '2024-02-30' at row 2", 1292, "Incorrect date value: '2024-02-30' for column 'd' at row 2"},
		{"column 'e': data too long: 14 characters for VARCHAR(5) at row 2", 1406, "Data too long for column 'e' at row 2"},
		{"column 'b': value 300 is out of range for TINYINT at row 3", 1264, "Out of range value for column 'b' at row 3"},
		{"column 'd': incorrect date value: '2024-02-30'", 1292, "Incorrect date value: '2024-02-30' for column 'd' at row 1"},
	} {
		code := mysqlErrorCode(errors.New(tc.msg))
		if code != tc.code {
			t.Errorf("%q: code %d, want %d", tc.msg, code, tc.code)
			continue
		}
		if got := mysqlStandardMessage(code, tc.msg, "db"); got != tc.text {
			t.Errorf("%q: message %q, want %q", tc.msg, got, tc.text)
		}
	}
}

// BIGINT UNSIGNED result columns carry the UNSIGNED flag: binary results
// send the value's two's-complement bits, so 18446744073709551615 read as
// -1 without it.
func TestBigintUnsignedColumnFlag(t *testing.T) {
	_, _, _, _, flags := mysqlColumnTypeForSQL("BIGINT UNSIGNED")
	if flags&mysqlColumnFlagUnsigned == 0 {
		t.Fatalf("BIGINT UNSIGNED flags = %x, want UNSIGNED", flags)
	}
	if _, _, _, _, flags := mysqlColumnTypeForSQL("BIGINT"); flags&mysqlColumnFlagUnsigned != 0 {
		t.Fatalf("BIGINT flags = %x", flags)
	}
}
