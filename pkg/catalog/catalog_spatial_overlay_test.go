package catalog

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func spatialEval(t *testing.T, c *Catalog, sql string) interface{} {
	t.Helper()
	stmt, err := query.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	_, rows, err := c.Select(stmt.(*query.SelectStmt), nil)
	if err != nil {
		t.Fatalf("Select(%q): %v", sql, err)
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("Select(%q) rows = %v", sql, rows)
	}
	return rows[0][0]
}

// The expected texts are MySQL 8.4.13's. Overlapping polygons used to come
// back unchanged (ST_Difference), as a MULTIPOLYGON of both inputs
// (ST_Union) or as a self-intersecting ring (ST_Intersection of a concave
// polygon).
func TestSpatialOverlayMatchesMySQL(t *testing.T) {
	c := newPartitionTestCatalog(t)
	sq02 := `ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))')`
	cases := []struct{ expr, want string }{
		{`ST_Difference(` + sq02 + `, ST_GeomFromText('POLYGON((1 0,3 0,3 2,1 2,1 0))'))`, "POLYGON((1 2,0 2,0 0,1 0,1 2))"},
		{`ST_SymDifference(` + sq02 + `, ST_GeomFromText('POLYGON((1 0,3 0,3 2,1 2,1 0))'))`, "MULTIPOLYGON(((1 2,0 2,0 0,1 0,1 2)),((2 2,2 0,3 0,3 2,2 2)))"},
		{`ST_Intersection(ST_GeomFromText('POLYGON((0 2,4 2,4 3,0 3,0 2))'), ST_GeomFromText('POLYGON((0 0,4 0,4 4,3 4,3 1,1 1,1 4,0 4,0 0))'))`, "MULTIPOLYGON(((0 3,0 2,1 2,1 3,0 3)),((3 3,3 2,4 2,4 3,3 3)))"},
		{`ST_Intersection(` + sq02 + `, ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))'))`, "POLYGON((1 2,1 1,2 1,2 2,1 2))"},
		{`ST_Union(` + sq02 + `, ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))'))`, "POLYGON((1 2,0 2,0 0,2 0,2 1,3 1,3 3,1 3,1 2))"},
		{`ST_Difference(` + sq02 + `, ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))'))`, "POLYGON((1 2,0 2,0 0,2 0,2 1,1 1,1 2))"},
		{`ST_Difference(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), ST_GeomFromText('POLYGON((2 2,4 2,4 4,2 4,2 2))'))`, "POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))"},
		{`ST_Intersection(ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'), ST_GeomFromText('POLYGON((1 0,2 0,2 1,1 1,1 0))'))`, "LINESTRING(1 0,1 1)"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'), ST_GeomFromText('POLYGON((5 5,6 5,6 6,5 6,5 5))'))`, "MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((5 5,6 5,6 6,5 6,5 5)))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))'), ST_GeomFromText('POLYGON((1 1,3 1,3 5,1 5,1 1))'))`, "POLYGON((1 4,0 4,0 0,4 0,4 4,3 4,3 5,1 5,1 4))"},
		{`ST_Difference(` + sq02 + `, ` + sq02 + `)`, "GEOMETRYCOLLECTION EMPTY"},
		{`ST_Intersection(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))'), ST_GeomFromText('POLYGON((2 2,6 2,6 6,2 6,2 2))'))`, "POLYGON((2 4,2 2,4 2,4 4,2 4))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))'), ST_GeomFromText('LINESTRING(-1 2,5 2)'))`, "GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),LINESTRING(-1 2,0 2),LINESTRING(4 2,5 2))"},
		{`ST_Union(ST_GeomFromText('POLYGON((4 4,0 4,0 0,4 0,4 4))'), ST_GeomFromText('POLYGON((2 2,6 2,6 6,2 6,2 2))'))`, "POLYGON((4 2,6 2,6 6,2 6,2 4,0 4,0 0,4 0,4 2))"},
		{`ST_SymDifference(` + sq02 + `, ` + sq02 + `)`, "GEOMETRYCOLLECTION EMPTY"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,2 0,1 1,2 2,0 2,0 0))'), ST_GeomFromText('POLYGON((1 0.5,3 0.5,3 1.5,1 1.5,1 0.5))'))`, "POLYGON((1.5 1.5,2 2,0 2,0 0,2 0,1.5 0.5,3 0.5,3 1.5,1.5 1.5))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'), ST_GeomFromText('POINT(5 5)'))`, "GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 1,0 0)),POINT(5 5))"},
		{`ST_Union(ST_GeomFromText('GEOMETRYCOLLECTION(POINT(9 9),LINESTRING(5 5,6 6))'), ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'))`, "GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 1,0 0)),LINESTRING(5 5,6 6),POINT(9 9))"},
		{`ST_Difference(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), ST_GeomFromText('MULTIPOLYGON(((2 2,4 2,4 4,2 4,2 2)),((6 6,8 6,8 8,6 8,6 6)))'))`, "POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2),(6 6,6 8,8 8,8 6,6 6))"},
		{`ST_Intersection(ST_GeomFromText('POLYGON((0 0,6 0,6 2,0 2,0 0))'), ST_GeomFromText('MULTIPOLYGON(((1 -1,2 -1,2 3,1 3,1 -1)),((4 -1,5 -1,5 3,4 3,4 -1)))'))`, "MULTIPOLYGON(((1 2,1 0,2 0,2 2,1 2)),((4 2,4 0,5 0,5 2,4 2)))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,6 0,6 2,0 2,0 0))'), ST_GeomFromText('MULTIPOLYGON(((1 -1,2 -1,2 3,1 3,1 -1)),((4 -1,5 -1,5 3,4 3,4 -1)))'))`, "POLYGON((1 2,0 2,0 0,1 0,1 -1,2 -1,2 0,4 0,4 -1,5 -1,5 0,6 0,6 2,5 2,5 3,4 3,4 2,2 2,2 3,1 3,1 2))"},
		{`ST_Intersection(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(4 4,6 4,6 6,4 6,4 4))'), ST_GeomFromText('POLYGON((2 2,8 2,8 8,2 8,2 2))'))`, "POLYGON((2 2,8 2,8 8,2 8,2 2),(4 4,4 6,6 6,6 4,4 4))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(4 4,6 4,6 6,4 6,4 4))'), ST_GeomFromText('POLYGON((5 5,7 5,7 7,5 7,5 5))'))`, "POLYGON((0 0,10 0,10 10,0 10,0 0),(6 5,6 4,4 4,4 6,5 6,5 5,6 5))"},
		{`ST_Union(` + sq02 + `, ST_GeomFromText('POLYGON((2 2,4 2,4 4,2 4,2 2))'))`, "MULTIPOLYGON(((2 2,0 2,0 0,2 0,2 2)),((2 2,4 2,4 4,2 4,2 2)))"},
		{`ST_Intersection(ST_GeomFromText('LINESTRING(0 0,1 0,2 0,5 0)'), ST_GeomFromText('POLYGON((0.5 -1,3 -1,3 1,0.5 1,0.5 -1))'))`, "LINESTRING(0.5 0,1 0,2 0,3 0)"},
		{`ST_Difference(ST_GeomFromText('LINESTRING(0 0,1 0,2 0,5 0)'), ST_GeomFromText('POLYGON((0.5 -1,3 -1,3 1,0.5 1,0.5 -1))'))`, "MULTILINESTRING((0 0,0.5 0),(3 0,5 0))"},
		{`ST_Difference(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))'), ` + sq02 + `)`, "POLYGON((0 2,2 2,2 0,4 0,4 4,0 4,0 2))"},
	}
	for _, tc := range cases {
		got := fmt.Sprint(spatialEval(t, c, "SELECT ST_AsText("+tc.expr+")"))
		if got != tc.want {
			t.Errorf("%s\n got %s\nwant %s", tc.expr, got, tc.want)
		}
	}
}

// Cases where Boost's vertex order (or its rounding of crossing points)
// differs; the point sets are MySQL's.
func TestSpatialOverlayEqualsMySQL(t *testing.T) {
	c := newPartitionTestCatalog(t)
	cases := []struct{ expr, mysql string }{
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'), ST_GeomFromText('POLYGON((1 0,3 0,3 2,1 2,1 0))'))`, "POLYGON((3 2,0 2,0 0,1 0,3 0,3 2))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))'), ST_GeomFromText('POLYGON((1 0,2 0,2 1,1 1,1 0))'))`, "POLYGON((2 1,0 1,0 0,1 0,2 0,2 1))"},
		{`ST_Difference(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2))'), ST_GeomFromText('POLYGON((3 0,5 0,5 10,3 10,3 0))'))`, "MULTIPOLYGON(((5 10,5 0,10 0,10 10,5 10)),((3 10,0 10,0 0,3 0,3 2,2 2,2 4,3 4,3 10)))"},
		{`ST_Union(ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((3 0,4 0,4 1,3 1,3 0)))'), ST_GeomFromText('POLYGON((0.5 0,3.5 0,3.5 1,0.5 1,0.5 0))'))`, "POLYGON((4 1,0 1,0 0,0.5 0,4 0,4 1))"},
		{`ST_Union(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'), ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'))`, "POLYGON((0 2,0 0,2 0,2 2,0 2))"},
		{`ST_Difference(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))'), ST_GeomFromText('POLYGON((1 -1,3 -1,3 5,1 5,1 -1))'))`, "MULTIPOLYGON(((3 4,3 0,4 0,4 4,3 4)),((1 4,0 4,0 0,1 0,1 4)))"},
		{`ST_Difference(ST_GeomFromText('POLYGON((0 0,6 0,6 2,0 2,0 0))'), ST_GeomFromText('MULTIPOLYGON(((1 -1,2 -1,2 3,1 3,1 -1)),((4 -1,5 -1,5 3,4 3,4 -1)))'))`, "MULTIPOLYGON(((2 2,2 0,4 0,4 2,2 2)),((1 2,0 2,0 0,1 0,1 2)),((5 2,5 0,6 0,6 2,5 2)))"},
		{`ST_SymDifference(ST_GeomFromText('POLYGON((0 0,6 0,6 2,0 2,0 0))'), ST_GeomFromText('POLYGON((1 -1,2 -1,2 3,1 3,1 -1))'))`, "MULTIPOLYGON(((2 0,6 0,6 2,2 2,2 0)),((2 0,1 0,1 -1,2 -1,2 0)),((2 2,2 3,1 3,1 2,2 2)),((1 0,1 2,0 2,0 0,1 0)))"},
	}
	for _, tc := range cases {
		sql := "SELECT ST_Equals(" + tc.expr + ", ST_GeomFromText('" + tc.mysql + "'))"
		if got := fmt.Sprint(spatialEval(t, c, sql)); got != "1" {
			text := spatialEval(t, c, "SELECT ST_AsText("+tc.expr+")")
			t.Errorf("%s\n got %v\nwant a geometry equal to %s", tc.expr, text, tc.mysql)
		}
	}
}

// Random polygons (concave ones, holes, shared edges and vertices): every
// sample point must be in the result exactly when the operation says, rings
// must be simple and oriented (shells counterclockwise, holes clockwise,
// holes inside their shells), and areas must add up.
func TestSpatialOverlayPointMembership(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	ops := []overlayOp{overlayIntersection, overlayUnion, overlayDifference}
	opName := []string{"intersection", "union", "difference"}
	for iter := 0; iter < 1500; iter++ {
		a := randomOverlayPolygon(rng)
		b := randomOverlayPolygon(rng)
		areas := [3]float64{}
		for oi, op := range ops {
			res := overlayPolygons(0, []*geometry{a}, []*geometry{b}, op)
			desc := fmt.Sprintf("iter %d %s\nA=%v\nB=%v\nresult=%v", iter, opName[oi], a.rings, b.rings, overlayRings(res))
			for _, p := range res {
				checkOverlayPolygon(t, p, desc)
				areas[oi] += polygonArea(p)
			}
			for s := 0; s < 60; s++ {
				pt := [2]float64{rng.Float64()*14 - 2, rng.Float64()*14 - 2}
				la, lb := polygonLocation(pt, a), polygonLocation(pt, b)
				lr := newRegionIndex(res).locate(pt)
				if la == locBoundary || lb == locBoundary || lr == locBoundary {
					continue
				}
				inA, inB := la == locInside, lb == locInside
				want := false
				switch op {
				case overlayIntersection:
					want = inA && inB
				case overlayUnion:
					want = inA || inB
				case overlayDifference:
					want = inA && !inB
				}
				if got := lr == locInside; got != want {
					t.Fatalf("%s\npoint %v: in result = %v, want %v", desc, pt, got, want)
				}
			}
		}
		areaA, areaB := polygonArea(a), polygonArea(b)
		if math.Abs(areas[1]-(areaA+areaB-areas[0])) > 1e-6 || math.Abs(areas[2]-(areaA-areas[0])) > 1e-6 {
			t.Fatalf("iter %d: areas A=%v B=%v inter=%v union=%v diff=%v\nA=%v\nB=%v", iter, areaA, areaB, areas[0], areas[1], areas[2], a.rings, b.rings)
		}
	}
}

func overlayRings(gs []*geometry) [][][][2]float64 {
	var out [][][][2]float64
	for _, g := range gs {
		out = append(out, g.rings)
	}
	return out
}

func polygonArea(p *geometry) float64 {
	area := 0.0
	for i, r := range p.rings {
		a := math.Abs(signedRingArea(openRing(r)))
		if i == 0 {
			area += a
		} else {
			area -= a
		}
	}
	return area
}

func checkOverlayPolygon(t *testing.T, p *geometry, desc string) {
	t.Helper()
	for i, r := range p.rings {
		if len(r) < 4 || r[0] != r[len(r)-1] {
			t.Fatalf("%s\nring %d not closed: %v", desc, i, r)
		}
		open := openRing(r)
		if area := signedRingArea(open); (i == 0) != (area > 0) {
			t.Fatalf("%s\nring %d has area %v (shells counterclockwise, holes clockwise)", desc, i, area)
		}
		seen := map[[2]float64]bool{}
		for _, v := range open {
			if seen[v] {
				t.Fatalf("%s\nring %d passes %v twice", desc, i, v)
			}
			seen[v] = true
		}
		n := len(open)
		for x := 0; x < n; x++ {
			for y := x + 2; y < n; y++ {
				if x == 0 && y == n-1 {
					continue
				}
				_, _, kind := segmentSegmentIntersection(open[x], open[(x+1)%n], open[y], open[(y+1)%n])
				if kind != 0 {
					t.Fatalf("%s\nring %d edges %d and %d meet", desc, i, x, y)
				}
			}
		}
		if i > 0 && !ringHoldsRing(p.rings[0], r) {
			t.Fatalf("%s\nhole %d is not inside its shell", desc, i)
		}
	}
}

// randomOverlayPolygon returns a rectangle, a star-shaped (often concave)
// polygon or a square with a square hole, on small integer coordinates so
// that edges and vertices often coincide.
func randomOverlayPolygon(rng *rand.Rand) *geometry {
	rect := func(x, y, w, h float64) [][2]float64 {
		return [][2]float64{{x, y}, {x + w, y}, {x + w, y + h}, {x, y + h}, {x, y}}
	}
	switch k := rng.Intn(10); {
	case k < 3:
		r := rect(float64(rng.Intn(7)), float64(rng.Intn(7)), float64(1+rng.Intn(5)), float64(1+rng.Intn(5)))
		if rng.Intn(3) == 0 {
			reverseKeepFirst(r[:len(r)-1])
		}
		return &geometry{kind: geomPolygon, rings: [][][2]float64{r}}
	case k < 8:
		for {
			cx, cy := float64(3+rng.Intn(5)), float64(3+rng.Intn(5))
			n := 3 + rng.Intn(6)
			var ring [][2]float64
			used := map[int]bool{}
			var angs []int
			for len(angs) < n {
				a := rng.Intn(72) * 5
				if !used[a] {
					used[a] = true
					angs = append(angs, a)
				}
			}
			sortInts(angs)
			for _, a := range angs {
				r := float64(1 + rng.Intn(5))
				v := [2]float64{math.Round(cx + r*math.Cos(float64(a)*math.Pi/180)), math.Round(cy + r*math.Sin(float64(a)*math.Pi/180))}
				ring = append(ring, v)
			}
			if !simpleTestRing(ring) || math.Abs(signedRingArea(ring)) < 0.5 {
				continue
			}
			ring = append(ring, ring[0])
			return &geometry{kind: geomPolygon, rings: [][][2]float64{ring}}
		}
	default:
		x, y := float64(rng.Intn(5)), float64(rng.Intn(5))
		s := float64(4 + rng.Intn(5))
		hx, hy := x+1+float64(rng.Intn(int(s)-2)), y+1+float64(rng.Intn(int(s)-2))
		hs := math.Max(1, math.Min(x+s-hx-1, y+s-hy-1))
		hole := rect(hx, hy, hs, hs)
		reverseKeepFirst(hole[:len(hole)-1])
		return &geometry{kind: geomPolygon, rings: [][][2]float64{rect(x, y, s, s), hole}}
	}
}

func sortInts(a []int) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// simpleTestRing reports whether an open ring has distinct vertices, no
// spikes and no meeting non-adjacent edges.
func simpleTestRing(r [][2]float64) bool {
	n := len(r)
	if n < 3 {
		return false
	}
	seen := map[[2]float64]bool{}
	for _, v := range r {
		if seen[v] {
			return false
		}
		seen[v] = true
	}
	for i := 0; i < n; i++ {
		a, b, c := r[i], r[(i+1)%n], r[(i+2)%n]
		if cross2D(a, b, c) == 0 && (b[0]-a[0])*(c[0]-b[0])+(b[1]-a[1])*(c[1]-b[1]) < 0 {
			return false
		}
		for j := i + 2; j < n; j++ {
			if i == 0 && j == n-1 {
				continue
			}
			if _, _, kind := segmentSegmentIntersection(a, b, r[j], r[(j+1)%n]); kind != 0 {
				return false
			}
		}
	}
	return true
}
