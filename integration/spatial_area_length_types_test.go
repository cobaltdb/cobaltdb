package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialAreaLengthTypes pins MySQL 8.4: ST_Area of anything but a
// (multi)polygon is 3516 (it was 0), and ST_Length of a point or polygon
// is NULL (it was an "Invalid GIS data" error).
func TestSpatialAreaLengthTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"SELECT ST_Area(ST_GeomFromText('LINESTRING(0 0, 3 4)'))", "POLYGON/MULTIPOLYGON value is a geometry of unexpected type LINESTRING in st_area."},
		{"SELECT ST_Area(POINT(1, 1))", "unexpected type POINT in st_area"},
		{"SELECT ST_Area(ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1))'))", "unexpected type GEOMCOLLECTION in st_area"},
	} {
		if _, err := db.Query(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.q, err, c.want)
		}
	}
	q := "SELECT ST_Length(POINT(1, 1)), ST_Length(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))')), ST_Length(ST_GeomFromText('MULTILINESTRING((0 0,3 4),(0 0,0 1))')), ST_Area(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))'))"
	if got := rowsToStr(t, db, ctx, q); got != "NULL|NULL|6|16" {
		t.Errorf("%s = %s, want NULL|NULL|6|16", q, got)
	}
}
