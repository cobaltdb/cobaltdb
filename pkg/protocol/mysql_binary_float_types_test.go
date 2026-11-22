package protocol

import "testing"

// TestBinaryAndFloatColumnTypes pins MySQL 8.4's column definitions:
// VARBINARY(n)/BINARY(n) are (VAR)STRING with the binary character set
// and n bytes (they were BLOBs), TINY/MEDIUM/LONGBLOB carry their byte
// limits, and FLOAT columns are FLOAT, their text values written with six
// significant digits.
func TestBinaryAndFloatColumnTypes(t *testing.T) {
	for sqlType, want := range map[string]struct {
		typ    byte
		length uint32
	}{
		"VARBINARY(4)": {MySQLTypeVarString, 4},
		"BINARY(3)":    {MySQLTypeString, 3},
		"TINYBLOB":     {MySQLTypeBlob, 255},
		"MEDIUMBLOB":   {MySQLTypeBlob, 16777215},
		"FLOAT":        {MySQLTypeFloat, 12},
	} {
		typ, charset, length, _, flags := mysqlColumnTypeForSQL(sqlType)
		if typ != want.typ || length != want.length {
			t.Errorf("%s: type %d length %d, want %d %d", sqlType, typ, length, want.typ, want.length)
		}
		if sqlType != "FLOAT" && (charset != mysqlCharsetBinary || flags&mysqlColumnFlagBinary == 0) {
			t.Errorf("%s: charset %d flags %#x, want binary", sqlType, charset, flags)
		}
	}
	row := []interface{}{float64(float32(0.1)), int64(1234567)}
	formatDecimals(row, []int{floatTextScale, floatTextScale})
	if row[0] != "0.1" || row[1] != "1234570" {
		t.Errorf("FLOAT text = %v, want [0.1 1234570]", row)
	}
}
