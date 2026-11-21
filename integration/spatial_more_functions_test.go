package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialMoreFunctions pins MySQL 8.4's results (Boost Geometry) for
// spatial functions that did not exist: ST_SwapXY, ST_Validate,
// ST_ConvexHull, ST_Simplify (a ring restarts at the vertex farthest from
// its first), ST_IsSimple, ST_Buffer of a point with ST_Buffer_Strategy
// (coordinates as glibc rounds them) and its errors.
func TestSpatialMoreFunctions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"SELECT ST_AsText(ST_SwapXY(ST_GeomFromText('LINESTRING(1 2, 3 4)'))), ST_AsText(ST_SwapXY(POINT(1, 2)))", "LINESTRING(2 1,4 3)|POINT(2 1)"},
		{"SELECT ST_AsText(ST_ConvexHull(ST_GeomFromText('MULTIPOINT((0 0),(1 1),(2 0),(1 0.5),(1 2))'))), ST_AsText(ST_ConvexHull(ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2)'))), ST_AsText(ST_ConvexHull(POINT(1,1)))", "POLYGON((0 0,2 0,1 2,0 0))|LINESTRING(0 0,2 2)|POINT(1 1)"},
		{"SELECT ST_AsText(ST_ConvexHull(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 2 1, 0 4, 0 0))')))", "POLYGON((0 0,4 0,4 4,0 4,0 0))"},
		{"SELECT ST_AsText(ST_Simplify(ST_GeomFromText('LINESTRING(0 0, 1 0.1, 2 -0.1, 3 5, 4 6, 5 7, 6 8.1, 7 9)'), 0.5))", "LINESTRING(0 0,2 -0.1,3 5,7 9)"},
		{"SELECT ST_AsText(ST_Simplify(ST_GeomFromText('POLYGON((0 0, 5 0.01, 10 0, 10 10, 0 10, 0 0))'), 1))", "POLYGON((10 10,0 10,0 0,10 0,10 10))"},
		{"SELECT ST_IsSimple(ST_GeomFromText('LINESTRING(0 0, 2 2, 0 2, 2 0)')), ST_IsSimple(ST_GeomFromText('LINESTRING(0 0, 1 1, 2 0)')), ST_IsSimple(ST_GeomFromText('MULTIPOINT((1 1),(1 1))')), ST_IsSimple(POINT(1,1)), ST_IsSimple(ST_GeomFromText('LINESTRING(0 0, 1 1, 0 0)')), ST_IsSimple(ST_GeomFromText('LINESTRING(0 0,1 0,1 1,0 0)'))", "0|1|0|1|0|1"},
		{"SELECT ST_AsText(ST_Validate(ST_GeomFromText('POLYGON((0 0, 1 1, 1 0, 0 1, 0 0))'))), ST_AsText(ST_Validate(POINT(1, 2)))", "NULL|POINT(1 2)"},
		{"SELECT ST_AsText(ST_Buffer(POINT(0, 0), 1, ST_Buffer_Strategy('point_square'))), ST_NumPoints(ST_ExteriorRing(ST_Buffer(POINT(0, 0), 1))), ROUND(ST_Area(ST_Buffer(POINT(0, 0), 1)), 6), ROUND(ST_Area(ST_Buffer(POINT(0, 0), 2, ST_Buffer_Strategy('point_circle', 8))), 6)", "POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))|33|3.121445|11.313708"},
		{"SELECT ST_AsText(ST_Buffer(POINT(0, 0), 1, ST_Buffer_Strategy('point_circle', 4)))", "POLYGON((1 0,-1.8369701987210297e-16 1,-1 -1.2246467991473532e-16,6.123233995736766e-17 -1,1 0))"},
		{"SELECT ST_AsText(ST_Buffer(POINT(0, 0), 0)), ST_Buffer(NULL, 1), HEX(ST_Buffer_Strategy('point_circle', 8)), HEX(ST_Buffer_Strategy('point_square'))", "POINT(0 0)|NULL|050000000000000000002040|060000000000000000000000"},
		{"SELECT ST_Contains(ST_Buffer(POINT(0, 0), 10), POINT(3, 4)), ST_Contains(ST_Buffer(POINT(0, 0), 10), POINT(9, 9))", "1|0"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT ST_Buffer(POINT(0, 0), -1)"); err == nil || !strings.Contains(err.Error(), "Incorrect arguments to st_buffer") {
		t.Errorf("negative point buffer: %v", err)
	}
}
