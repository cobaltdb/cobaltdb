package catalog

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// The expected values are MySQL 8.4.13's. ST_Buffer of anything but a
// point used to fail as not supported.
func TestSTBufferMatchesMySQL(t *testing.T) {
	c := newPartitionTestCatalog(t)
	l := `ST_GeomFromText('LINESTRING(0 0,10 0,10 10)')`
	sq := `ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')`
	texts := []struct{ expr, want string }{
		{`ST_Buffer(` + l + `, 1, ST_Buffer_Strategy('end_flat'), ST_Buffer_Strategy('join_miter', 5))`, "POLYGON((9 1,0 1,0 -1,10 -1,11 -1,11 0,11 10,9 10,9 1))"},
		{`ST_Buffer(` + l + `, 1, ST_Buffer_Strategy('end_flat'), ST_Buffer_Strategy('join_round', 8))`, "POLYGON((9 1,0 1,0 -1,10 -1,10.707106781186548 -0.7071067811865475,11 0,11 10,9 10,9 1))"},
		{`ST_Buffer(` + l + `, 1, ST_Buffer_Strategy('end_flat'), ST_Buffer_Strategy('join_round', 3))`, "POLYGON((9 1,0 1,0 -1,10 -1,11 0,11 10,9 10,9 1))"},
		{`ST_Buffer(` + sq + `, -6)`, "GEOMETRYCOLLECTION EMPTY"},
		{`ST_Buffer(ST_GeomFromText('LINESTRING(0 0,10 0)'), 0)`, "LINESTRING(0 0,10 0)"},
		{`ST_Buffer(` + sq + `, 0)`, "POLYGON((0 0,10 0,10 10,0 10,0 0))"},
		{`ST_Buffer(ST_GeomFromText('GEOMETRYCOLLECTION EMPTY'), 1)`, "GEOMETRYCOLLECTION EMPTY"},
		{`ST_Buffer(POINT(0, 0), 1, ST_Buffer_Strategy('point_circle', 2))`, "POLYGON((1 0,-0.5000000000000004 0.8660254037844384,-0.4999999999999998 -0.8660254037844387,1 0))"},
	}
	for _, tc := range texts {
		if got := spatialEval(t, c, "SELECT ST_AsText("+tc.expr+")"); fmt.Sprint(got) != tc.want {
			t.Errorf("%s\n got %v\nwant %s", tc.expr, got, tc.want)
		}
	}
	// Boost's vertex order and repeated points are not reproduced; the
	// areas are MySQL's.
	areas := []struct{ expr, want string }{
		{`ST_Buffer(ST_GeomFromText('LINESTRING(0 9,0 6,2 8)'), 3, ST_Buffer_Strategy('join_miter', 1.5))`, "57.043423"},
		{`ST_Buffer(ST_GeomFromText('LINESTRING(3 4,2 5,1 6,3 7)'), 0.5, ST_Buffer_Strategy('end_flat'))`, "4.952797"},
		{`ST_Buffer(ST_GeomFromText('LINESTRING(9 4,13 3,15 5,15 7)'), 1, ST_Buffer_Strategy('join_round', 4), ST_Buffer_Strategy('end_round', 16))`, "20.766429"},
		{`ST_Buffer(ST_GeomFromText('LINESTRING(3 4,4 3,5 7,9 10,11 14)'), 1.5, ST_Buffer_Strategy('join_round', 32), ST_Buffer_Strategy('end_round', 7))`, "49.838241"},
		{`ST_Buffer(ST_GeomFromText('MULTILINESTRING((8 4,4 3,8 7,9 7,7 4),(3 0,2 -2,3 -5,4 -3))'), 3, ST_Buffer_Strategy('join_miter', 5), ST_Buffer_Strategy('end_round', 7))`, "163.353611"},
		{`ST_Buffer(ST_GeomFromText('POLYGON((4 0,10 0,10 6,4 6,4 0),(7 1,9 1,9 3,7 3,7 1))'), -0.5, ST_Buffer_Strategy('join_round', 8))`, "16.292893"},
		{`ST_Buffer(ST_GeomFromText('POLYGON((0 3,7 3,7 10,0 10,0 3),(1 7,2 7,2 8,1 8,1 7))'), 1.5, ST_Buffer_Strategy('join_miter', 2))`, "100"},
		{`ST_Buffer(ST_GeomFromText('MULTIPOLYGON(((6 9,7 10,5 10,3 10,5 6,7 6,7 7,6 8,6 9)),((25 9,26 9,26 4,25 4,25 9)))'), -0.3)`, "7.645403"},
		{`ST_Buffer(ST_GeomFromText('MULTILINESTRING((9 7,13 4,17 3,19 3,20 2,18 -2,14 -1),(7 9,7 13,10 16,12 14,12 15,13 13))'), 2, ST_Buffer_Strategy('join_round', 8), ST_Buffer_Strategy('end_flat'))`, "133.948184"},
		{`ST_Buffer(ST_GeomFromText('MULTILINESTRING((2 0,0 4,-1 5,1 5),(5 6,4 8))'), 1.5, ST_Buffer_Strategy('join_round', 8))`, "41.930126"},
		{`ST_Buffer(ST_GeomFromText('POLYGON((5 5,6 5,6 1,5 1,5 5))'), 1.5, ST_Buffer_Strategy('join_round', 5))`, "25.363961"},
		// The path turns back at (6 16): Boost puts an end cap there.
		{`ST_Buffer(ST_GeomFromText('LINESTRING(4 14,6 16,3 13)'), 1, ST_Buffer_Strategy('join_round', 8), ST_Buffer_Strategy('end_round', 8))`, "11.313708"},
		// Douglas-Peucker at a thousandth of the distance drops most of
		// this 2000-gon's vertices before buffering, as Boost does.
		{`ST_Buffer(ST_Buffer(POINT(0, 0), 100, ST_Buffer_Strategy('point_circle', 2000)), 5)`, "34635.236217"},
	}
	for _, tc := range areas {
		if got := spatialEval(t, c, "SELECT CAST(ROUND(ST_Area("+tc.expr+"), 6) AS CHAR)"); fmt.Sprint(got) != tc.want {
			t.Errorf("ST_Area(%s)\n got %v\nwant %s", tc.expr, got, tc.want)
		}
	}
	errs := []struct{ expr, want string }{
		{`ST_Buffer(ST_GeomFromText('LINESTRING(0 0,10 0)'), 1, ST_Buffer_Strategy('point_circle', 8))`, "Incorrect arguments to st_buffer"},
		{`ST_Buffer(POINT(0, 0), 1, ST_Buffer_Strategy('join_round', 8))`, "Incorrect arguments to st_buffer"},
		{`ST_Buffer(` + sq + `, -1, ST_Buffer_Strategy('end_flat'))`, "Incorrect arguments to st_buffer"},
		{`ST_Buffer(ST_GeomFromText('LINESTRING(0 0,10 0)'), 1, ST_Buffer_Strategy('end_flat'), ST_Buffer_Strategy('end_round', 4))`, "Incorrect arguments to st_buffer"},
		{`ST_Buffer(ST_GeomFromText('LINESTRING(0 0,10 0)'), -1)`, "Incorrect arguments to st_buffer"},
		{`ST_Buffer(ST_GeomFromText('GEOMETRYCOLLECTION(POLYGON((0 0,10 0,10 10,0 10,0 0)),LINESTRING(20 0,30 0))'), -1)`, "Incorrect arguments to st_buffer"},
		{`ST_Buffer(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))', 4326), 1)`, "st_buffer(POLYGON) has not been implemented for geographic spatial reference systems."},
		{`ST_Buffer_Strategy('end_round', 65537)`, "Parameter points_per_circle exceeds the maximum number of points in a geometry (65536) in function st_buffer_strategy."},
	}
	for _, tc := range errs {
		stmt, err := query.Parse("SELECT " + tc.expr)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Select(stmt.(*query.SelectStmt), nil); err == nil || err.Error() != tc.want {
			t.Errorf("%s: err = %v, want %q", tc.expr, err, tc.want)
		}
	}
}

// WKT writes a coordinate below 1 with an exponent when its fixed form
// would pass 25 characters, as MySQL 8.4.13 does.
func TestWKTSmallNumbers(t *testing.T) {
	c := newPartitionTestCatalog(t)
	cases := []struct{ expr, want string }{
		{"POINT(1.2345e-15, 1.23456789e-15)", "POINT(0.0000000000000012345 0.00000000000000123456789)"},
		{"POINT(1.234567891e-15, -1.23456789e-15)", "POINT(1.234567891e-15 -1.23456789e-15)"},
		{"POINT(1.2345678901234567e-5, 1.2345678901234567e-9)", "POINT(0.000012345678901234568 1.2345678901234566e-9)"},
		{"POINT(-1.0718754395722282e-15, 1.5e-16)", "POINT(-1.0718754395722282e-15 1.5e-16)"},
		{"POINT(123456789012345678, 0.0000001)", "POINT(1.2345678901234568e17 0.0000001)"},
	}
	for _, tc := range cases {
		if got := spatialEval(t, c, "SELECT ST_AsText("+tc.expr+")"); fmt.Sprint(got) != tc.want {
			t.Errorf("ST_AsText(%s) = %v, want %s", tc.expr, got, tc.want)
		}
	}
}

// MySQL 8.4.13 refuses a MULTIPOINT mixing its two point forms and the
// GEOMCOLLECTION keyword in WKT (it names only the type).
func TestWKTRefusesMixedForms(t *testing.T) {
	for _, text := range []string{"MULTIPOINT((1 2),3 4)", "MULTIPOINT(1 2,(3 4))", "GEOMCOLLECTION(POINT(1 2))", "GEOMCOLLECTION EMPTY"} {
		if _, ok := parseWKT(text, 0); ok {
			t.Errorf("parseWKT(%q) accepted", text)
		}
	}
	for _, text := range []string{"MULTIPOINT((1 2),(3 4))", "MULTIPOINT(1 2,3 4)", "GEOMETRYCOLLECTION(POINT(1 2))"} {
		if _, ok := parseWKT(text, 0); !ok {
			t.Errorf("parseWKT(%q) refused", text)
		}
	}
}

// TestSTBufferPointMembership checks random buffers of linestrings and
// polygons against the distance they stand for: a point well within the
// distance of the geometry is in its buffer, a point beyond it is not
// (round joins and ends of 32 points per circle fall short of the circle by
// under 0.5%; Boost's input simplification moves edges by a thousandth of
// the distance), and every ring is closed, simple and oriented.
func TestSTBufferPointMembership(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	s, _ := readBufferStrategies(nil)
	for iter := 0; iter < 400; iter++ {
		var g *geometry
		var segs [][2][2]float64
		if rng.Intn(2) == 0 {
			x, y := float64(rng.Intn(10)), float64(rng.Intn(10))
			pts := [][2]float64{{x, y}}
			for n := 2 + rng.Intn(6); len(pts) < n; {
				x, y = x+float64(rng.Intn(9)-4), y+float64(rng.Intn(9)-4)
				if p := [2]float64{x, y}; p != pts[len(pts)-1] {
					pts = append(pts, p)
				}
			}
			g = &geometry{kind: geomLineString, pts: pts}
			for i := 1; i < len(pts); i++ {
				segs = append(segs, [2][2]float64{pts[i-1], pts[i]})
			}
		} else {
			g = randomOverlayPolygon(rng)
			for _, r := range g.rings {
				for i := 1; i < len(r); i++ {
					segs = append(segs, [2][2]float64{r[i-1], r[i]})
				}
			}
		}
		d := []float64{0.5, 1, 1.5, 2.5}[rng.Intn(4)]
		if g.kind == geomPolygon && rng.Intn(2) == 0 {
			d = -d
		}
		r := math.Abs(d)
		res := bufferGeometry(g, d, s)
		desc := fmt.Sprintf("iteration %d: ST_Buffer(%s, %v) = %s", iter, g.wkt(), d, res.wkt())
		var polys []*geometry
		switch res.kind {
		case geomPolygon:
			polys = []*geometry{res}
		case geomMultiPolygon:
			polys = res.parts
		case geomGeometryCollection:
			if !res.isEmpty() {
				t.Fatalf("%s: unexpected collection", desc)
			}
		default:
			t.Fatalf("%s: unexpected kind", desc)
		}
		for _, p := range polys {
			checkOverlayPolygon(t, p, desc)
		}
		for k := 0; k < 300; k++ {
			p := [2]float64{rng.Float64()*24 - 6, rng.Float64()*24 - 6}
			dist := math.Inf(1)
			for _, sg := range segs {
				dist = math.Min(dist, math.Sqrt(pointSegmentSqDist(p, sg[0], sg[1])))
			}
			in := newRegionIndex(polys).locate(p) == locInside
			var wantIn, wantOut bool
			switch {
			case g.kind == geomLineString:
				wantIn, wantOut = dist < r*0.99, dist > r*1.002
			case d > 0:
				inside := polygonLocation(p, g) == locInside
				wantIn, wantOut = inside || dist < r*0.99, !inside && dist > r*1.002
			default:
				inside := polygonLocation(p, g) == locInside
				wantIn, wantOut = inside && dist > r*1.002, !inside || dist < r*0.99
			}
			if (wantIn && !in) || (wantOut && in) {
				t.Fatalf("%s\npoint %v at distance %v: in buffer = %v", desc, p, dist, in)
			}
		}
	}
}

// A long zigzag line has thousands of pieces; merging them must stay far
// from quadratic (it took 5 s before the overlay indexed its edges).
func TestSTBufferManyPieces(t *testing.T) {
	var sb strings.Builder
	sb.WriteString("LINESTRING(")
	for i := 0; i < 2000; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%v %v", float64(i)*0.5, float64((i*7)%11)*0.3)
	}
	sb.WriteByte(')')
	c := newPartitionTestCatalog(t)
	got := spatialEval(t, c, "SELECT CAST(ROUND(ST_Area(ST_Buffer(ST_GeomFromText('"+sb.String()+"'), 1)), 6) AS CHAR)")
	if fmt.Sprint(got) != "4032.362949" { // MySQL 8.4.13
		t.Errorf("area = %v, want 4032.362949", got)
	}
}
