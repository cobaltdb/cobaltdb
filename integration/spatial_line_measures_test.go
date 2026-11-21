package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialLineMeasures pins MySQL 8.4's results for MBROverlaps (Boost's
// box overlap with flat boxes needing a strictly inner coordinate),
// ST_LineInterpolatePoint(s) and ST_PointAtDistance (Boost's walk, which
// places each repeated point from the previous one), and the discrete
// ST_FrechetDistance / ST_HausdorffDistance with their errors.
func TestSpatialLineMeasures(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	g := func(wkt string) string { return "ST_GeomFromText('" + wkt + "')" }
	for _, c := range []struct{ q, want string }{
		{"SELECT MBROverlaps(" + g("POLYGON((0 0,2 0,2 2,0 2,0 0))") + ", " + g("POLYGON((1 1,3 1,3 3,1 3,1 1))") + "), MBROverlaps(" + g("POLYGON((0 0,4 0,4 4,0 4,0 0))") + ", " + g("POLYGON((1 1,2 1,2 2,1 2,1 1))") + "), MBROverlaps(" + g("POLYGON((0 0,1 0,1 1,0 1,0 0))") + ", " + g("POLYGON((1 0,2 0,2 1,1 1,1 0))") + "), MBROverlaps(POINT(1, 1), POINT(1, 1))", "1|0|0|0"},
		{"SELECT MBROverlaps(" + g("LINESTRING(0 0,2 0)") + ", " + g("LINESTRING(1 0,3 0)") + "), MBROverlaps(" + g("LINESTRING(0 0,2 0)") + ", " + g("LINESTRING(1 -1,1 1)") + "), MBROverlaps(" + g("LINESTRING(0 0,2 0)") + ", " + g("LINESTRING(1 0,1 1)") + "), MBROverlaps(" + g("LINESTRING(0 0,4 0)") + ", " + g("LINESTRING(1 0,2 0)") + ")", "1|1|0|0"},
		{"SELECT MBROverlaps(" + g("LINESTRING(-1 0,2 0)") + ", " + g("POLYGON((0 -1,3 -1,3 1,0 1,0 -1))") + "), MBROverlaps(" + g("LINESTRING(0 0,2 0)") + ", " + g("POLYGON((0 -1,3 -1,3 1,0 1,0 -1))") + "), MBROverlaps(" + g("LINESTRING(-1 0,2 0)") + ", " + g("POLYGON((0 0,3 0,3 1,0 1,0 0))") + "), MBROverlaps(NULL, POINT(1, 1))", "1|0|0|NULL"},
		{"SELECT ST_AsText(ST_LineInterpolatePoint(" + g("LINESTRING(0 0,10 0,10 10)") + ", 0.75)), ST_AsText(ST_LineInterpolatePoint(" + g("LINESTRING(0 0,3 4)") + ", 0)), ST_AsText(ST_LineInterpolatePoint(" + g("LINESTRING(0 0,3 4)") + ", 1)), ST_AsText(ST_LineInterpolatePoint(" + g("LINESTRING(0 0,0 0,1 0)") + ", 0.5))", "POINT(10 5)|POINT(0 0)|POINT(3 4)|POINT(0.5 0)"},
		{"SELECT ST_AsText(ST_LineInterpolatePoints(" + g("LINESTRING(0 0,10 0,10 10)") + ", 0.3)), ST_AsText(ST_LineInterpolatePoints(" + g("LINESTRING(0 0,3 0,3 3)") + ", 0.25)), ST_AsText(ST_LineInterpolatePoints(" + g("LINESTRING(0 0,10 0)") + ", 0))", "MULTIPOINT((6 0),(10 2),(10 8))|MULTIPOINT((1.5 0),(3 0),(3 1.5),(3 3))|MULTIPOINT((0 0))"},
		{"SELECT ST_AsText(ST_LineInterpolatePoints(" + g("LINESTRING(0 0,1 0)") + ", 0.1))", "MULTIPOINT((0.1 0),(0.2 0),(0.30000000000000004 0),(0.4 0),(0.5 0),(0.6 0),(0.7 0),(0.7999999999999998 0),(0.8999999999999998 0),(0.9999999999999999 0))"},
		{"SELECT ST_AsText(ST_PointAtDistance(" + g("LINESTRING(0 0,10 0,10 10)") + ", 15)), ST_AsText(ST_PointAtDistance(" + g("LINESTRING(0 0,3 4,3 10)") + ", 7.5)), ST_AsText(ST_PointAtDistance(" + g("LINESTRING(0.1 0.7,1.3 1.9,2 0)") + ", 1.7))", "POINT(10 5)|POINT(3 6.5)|POINT(1.3010176615600602 1.897237775765551)"},
		{"SELECT ST_FrechetDistance(" + g("LINESTRING(0 0,1 1,2 0)") + ", " + g("LINESTRING(0 1,1 2,2 1)") + "), ST_FrechetDistance(" + g("LINESTRING(0 0,4 0)") + ", " + g("LINESTRING(0 1,1 1,2 1,3 1,4 1)") + "), ST_FrechetDistance(" + g("LINESTRING(0 0,4 0)") + ", " + g("LINESTRING(0 0,4 0)") + ")", "1|2.23606797749979|0"},
		{"SELECT ST_HausdorffDistance(" + g("LINESTRING(0 0,10 0)") + ", " + g("LINESTRING(5 1,5 2)") + "), ST_HausdorffDistance(" + g("MULTIPOINT((0 0),(10 0))") + ", " + g("MULTIPOINT((0 1))") + "), ST_HausdorffDistance(" + g("MULTIPOINT((0 1))") + ", " + g("MULTIPOINT((0 0),(10 0))") + "), ST_HausdorffDistance(POINT(0, 0), " + g("MULTIPOINT((0 1),(5 5))") + ")", "5.0990195135927845|10.04987562112089|1|1"},
		{"SELECT ST_HausdorffDistance(" + g("MULTILINESTRING((0 1,1 2),(9 9,9 8))") + ", " + g("LINESTRING(0 0,1 1)") + "), ST_HausdorffDistance(" + g("MULTILINESTRING((0 0,1 1),(5 5,6 6))") + ", " + g("MULTILINESTRING((0 1,1 2),(5 6,6 7))") + ")", "12.041594578792296|7.810249675906654"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT ST_LineInterpolatePoint(" + g("LINESTRING(0 0,3 4)") + ", 1.5)", "Distance value is out of range in 'st_lineinterpolatepoint'"},
		{"SELECT ST_LineInterpolatePoints(" + g("LINESTRING(0 0,3 4)") + ", -0.1)", "Distance value is out of range in 'st_lineinterpolatepoints'"},
		{"SELECT ST_PointAtDistance(" + g("LINESTRING(0 0,3 4,3 10)") + ", 11.5)", "Distance value is out of range in 'st_pointatdistance'"},
		{"SELECT ST_LineInterpolatePoint(POINT(0, 0), 0.5)", "LINESTRING value is a geometry of unexpected type POINT in st_lineinterpolatepoint."},
		{"SELECT ST_FrechetDistance(" + g("MULTILINESTRING((0 0,4 0))") + ", " + g("LINESTRING(0 0,4 0)") + ")", "st_frechetdistance(MULTILINESTRING, LINESTRING) has not been implemented for Cartesian spatial reference systems."},
		{"SELECT ST_HausdorffDistance(" + g("LINESTRING(0 0,1 1)") + ", " + g("MULTIPOINT((0 1))") + ")", "st_hausdorffdistance(LINESTRING, MULTIPOINT) has not been implemented for Cartesian spatial reference systems."},
	} {
		if _, err := db.Query(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.q, err, c.want)
		}
	}
}
