package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialCrossesOverlaps pins MySQL 8.4's ST_Crosses / ST_Overlaps
// (NULL for dimension pairs they are not defined for and for empty
// arguments, a line's odd endpoints as its boundary, holes as exterior),
// ST_Touches of points (NULL for two point sets), containment of a polygon
// over another's hole, and NULL relations of an empty geometry.
func TestSpatialCrossesOverlaps(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	g := func(wkt string) string { return "ST_GeomFromText('" + wkt + "')" }
	sq := g("POLYGON((0 0,2 0,2 2,0 2,0 0))")
	holed := g("POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))")
	empty := g("GEOMETRYCOLLECTION EMPTY")
	for _, c := range []struct{ q, want string }{
		{"SELECT ST_Crosses(" + g("LINESTRING(0 0,2 2)") + ", " + g("LINESTRING(0 2,2 0)") + "), ST_Crosses(" + g("LINESTRING(0 0,2 2)") + ", " + g("LINESTRING(1 1,3 3)") + "), ST_Crosses(" + g("LINESTRING(0 0,2 0)") + ", " + g("LINESTRING(1 0,1 1)") + "), ST_Crosses(" + g("LINESTRING(0 0,1 1,2 0)") + ", " + g("LINESTRING(0 1,1 1,2 2)") + "), ST_Crosses(" + g("LINESTRING(0 0,4 0)") + ", " + g("LINESTRING(1 -1,1 1,2 0,3 0)") + ")", "1|0|0|1|0"},
		{"SELECT ST_Crosses(" + g("LINESTRING(-1 1,3 1)") + ", " + sq + "), ST_Crosses(" + g("LINESTRING(0.5 1,1.5 1)") + ", " + sq + "), ST_Crosses(" + g("LINESTRING(-1 0,3 0)") + ", " + sq + "), ST_Crosses(" + g("LINESTRING(0 2,4 2)") + ", " + holed + "), ST_Crosses(" + sq + ", " + g("LINESTRING(-1 1,3 1)") + ")", "1|0|0|1|NULL"},
		{"SELECT ST_Crosses(" + g("MULTIPOINT((1 1),(5 5))") + ", " + sq + "), ST_Crosses(" + g("MULTIPOINT((0 0),(5 5))") + ", " + g("LINESTRING(0 0,2 2)") + "), ST_Crosses(" + g("MULTIPOINT((1 1),(5 0))") + ", " + g("LINESTRING(0 0,2 2)") + "), ST_Crosses(" + g("MULTIPOINT((1 1),(2 2))") + ", " + g("MULTIPOINT((2 2),(3 3))") + "), ST_Crosses(" + empty + ", " + sq + ")", "1|0|1|NULL|NULL"},
		{"SELECT ST_Overlaps(" + sq + ", " + g("POLYGON((1 1,3 1,3 3,1 3,1 1))") + "), ST_Overlaps(" + g("POLYGON((0 0,4 0,4 4,0 4,0 0))") + ", " + g("POLYGON((1 1,3 1,3 3,1 3,1 1))") + "), ST_Overlaps(" + g("POLYGON((0 0,1 0,1 1,0 1,0 0))") + ", " + g("POLYGON((1 0,2 0,2 1,1 1,1 0))") + "), ST_Overlaps(" + holed + ", " + g("POLYGON((0.5 0.5,3.5 0.5,3.5 3.5,0.5 3.5,0.5 0.5))") + "), ST_Overlaps(" + sq + ", " + sq + ")", "1|0|0|1|0"},
		{"SELECT ST_Overlaps(" + g("LINESTRING(0 0,2 2)") + ", " + g("LINESTRING(1 1,3 3)") + "), ST_Overlaps(" + g("LINESTRING(0 0,4 4)") + ", " + g("LINESTRING(1 1,2 2)") + "), ST_Overlaps(" + g("MULTIPOINT((1 1),(2 2))") + ", " + g("MULTIPOINT((2 2),(3 3))") + "), ST_Overlaps(" + g("MULTIPOINT((1 1),(2 2))") + ", " + g("MULTIPOINT((2 2),(1 1))") + "), ST_Overlaps(" + g("LINESTRING(0 0,2 2)") + ", " + sq + ")", "1|0|1|0|NULL"},
		{"SELECT ST_Contains(" + holed + ", " + g("POLYGON((0.5 0.5,3.5 0.5,3.5 3.5,0.5 3.5,0.5 0.5))") + "), ST_Contains(" + holed + ", " + g("POLYGON((0 0,4 0,4 1,0 1,0 0))") + "), ST_Within(" + g("POLYGON((1.5 1.5,2.5 1.5,2.5 2.5,1.5 2.5,1.5 1.5))") + ", " + holed + ")", "0|1|0"},
		{"SELECT ST_Touches(POINT(0, 5), " + g("POLYGON((0 0,10 0,10 10,0 10,0 0))") + "), ST_Touches(" + g("LINESTRING(0 0,1 1)") + ", POINT(0, 0)), ST_Touches(POINT(1, 1), " + g("LINESTRING(0 0,1 1,2 0)") + "), ST_Touches(POINT(0, 0), " + g("LINESTRING(0 0,1 1,0 1,0 0)") + "), ST_Touches(" + g("MULTIPOINT((0 0),(20 20))") + ", " + g("POLYGON((0 0,10 0,10 10,0 10,0 0))") + "), ST_Touches(POINT(1, 1), POINT(1, 1))", "1|1|0|0|1|NULL"},
		{"SELECT ST_Contains(" + empty + ", POINT(1, 1)), ST_Intersects(" + empty + ", POINT(1, 1)), ST_Equals(" + empty + ", POINT(1, 1)), ST_Equals(" + empty + ", " + empty + "), MBREquals(" + empty + ", " + empty + "), MBROverlaps(" + empty + ", POINT(1, 1)), ST_Touches(" + empty + ", POINT(1, 1))", "NULL|NULL|0|1|1|NULL|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
