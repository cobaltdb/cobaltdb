package protocol

import "testing"

// Spatial types go out as MySQL's GEOMETRY type (0xff), binary, with the
// longest blob's length, as MySQL 8.4 sends them.
func TestGeometryColumnType(t *testing.T) {
	for _, typ := range []string{"GEOMETRY", "POINT", "MULTIPOLYGON", "GEOMCOLLECTION"} {
		got, charset, length, _, flags := mysqlColumnTypeForSQL(typ)
		if got != MySQLTypeGeometry || charset != mysqlCharsetBinary || length != 4294967295 || flags&mysqlColumnFlagBinary == 0 {
			t.Errorf("%s: type %#x charset %d length %d flags %#x", typ, got, charset, length, flags)
		}
	}
}
