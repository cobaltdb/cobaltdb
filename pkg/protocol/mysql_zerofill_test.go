package protocol

import (
	"reflect"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// ZEROFILL columns are padded with zeros to their width in text results.
func TestFormatZerofill(t *testing.T) {
	defs := []mysqlColumnDefinition{{zerofill: 10}, {}, {zerofill: 7}, {zerofill: 5}, {zerofill: 3}}
	widths := zerofillColumns(defs)
	row := []interface{}{int64(42), int64(7), "1.50", nil, uint64(1234)}
	formatZerofill(row, widths)
	if want := []interface{}{"0000000042", int64(7), "0001.50", nil, uint64(1234)}; !reflect.DeepEqual(row, want) {
		t.Fatalf("got %#v, want %#v", row, want)
	}
	if zerofillColumns([]mysqlColumnDefinition{{}, {}}) != nil {
		t.Fatal("columns without ZEROFILL need no padding")
	}
	for typ, want := range map[string]int{
		"INT UNSIGNED ZEROFILL": 10, "INT(5) UNSIGNED ZEROFILL": 5, "BIGINT UNSIGNED ZEROFILL": 20,
		"TINYINT UNSIGNED ZEROFILL": 3, "DECIMAL(6,2) UNSIGNED ZEROFILL": 7, "DECIMAL(4) UNSIGNED ZEROFILL": 4,
		"FLOAT(7,2) UNSIGNED ZEROFILL": 7, "INT UNSIGNED": 0, "FLOAT UNSIGNED ZEROFILL": 0,
	} {
		if got, _ := catalog.ZerofillWidth(typ); got != want {
			t.Fatalf("ZerofillWidth(%q) = %d, want %d", typ, got, want)
		}
	}
}
