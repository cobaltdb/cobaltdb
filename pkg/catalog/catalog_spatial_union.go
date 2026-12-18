package catalog

import (
	"fmt"
	"math"
	"sort"
)

const spatialUnionEps = 1e-12

// stUnion implements MySQL 8.4's ST_Union(g1, g2) for Cartesian geometries.
func stUnion(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("ST_UNION requires 2 arguments")
	}
	a, b, err := geomPair("ST_UNION", args)
	if err != nil || a == nil || b == nil {
		return nil, err
	}
	if geographicSRID(a.srid) {
		return nil, errSpatialNotSupported
	}
	if a.isEmpty() && b.isEmpty() {
		return (&geometry{kind: geomGeometryCollection, srid: a.srid}).encode(), nil
	}
	if a.isEmpty() {
		return b.encode(), nil
	}
	if b.isEmpty() {
		return a.encode(), nil
	}

	var pts [][2]float64
	var lines [][][2]float64
	var polys []*geometry
	collectUnionParts(a, &pts, &lines, &polys)
	collectUnionParts(b, &pts, &lines, &polys)

	// Deduplicate / absorb polygons covered by another polygon.
	var keptPolys []*geometry
	for i, p := range polys {
		absorbed := false
		for j, other := range polys {
			if i == j {
				continue
			}
			if coversGeometry(other, p) {
				// If mutually equal, keep only the earlier index.
				if !coversGeometry(p, other) || j < i {
					absorbed = true
					break
				}
			}
		}
		if !absorbed {
			keptPolys = append(keptPolys, p)
		}
	}

	// Deduplicate identical or reversed linestrings, and drop linestrings fully
	// covered by a kept polygon.
	var keptLines [][][2]float64
	for _, ln := range lines {
		lnGeom := &geometry{kind: geomLineString, srid: a.srid, pts: ln}
		covered := false
		for _, poly := range keptPolys {
			if coversGeometry(poly, lnGeom) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		dup := false
		for _, existing := range keptLines {
			if lineStringsEqual(existing, ln) {
				dup = true
				break
			}
		}
		if !dup {
			keptLines = append(keptLines, ln)
		}
	}

	// Deduplicate points and drop points already covered by a kept line or polygon.
	var keptPts [][2]float64
	for _, pt := range pts {
		ptGeom := &geometry{kind: geomPoint, srid: a.srid, pts: [][2]float64{pt}}
		covered := false
		for _, poly := range keptPolys {
			if coversGeometry(poly, ptGeom) {
				covered = true
				break
			}
		}
		if !covered {
			for _, ln := range keptLines {
				lnGeom := &geometry{kind: geomLineString, srid: a.srid, pts: ln}
				if coversGeometry(lnGeom, ptGeom) {
					covered = true
					break
				}
			}
		}
		if covered {
			continue
		}
		dup := false
		for _, existing := range keptPts {
			if pointsNearEqual(existing, pt) {
				dup = true
				break
			}
		}
		if !dup {
			keptPts = append(keptPts, pt)
		}
	}

	return buildUnionGeometry(a.srid, keptPts, keptLines, keptPolys).encode(), nil
}

func collectUnionParts(g *geometry, pts *[][2]float64, lines *[][][2]float64, polys *[]*geometry) {
	if g == nil || g.isEmpty() {
		return
	}
	switch g.kind {
	case geomPoint:
		*pts = append(*pts, g.pts[0])
	case geomLineString:
		*lines = append(*lines, g.pts)
	case geomPolygon:
		*polys = append(*polys, g)
	case geomMultiPoint, geomMultiLineString, geomMultiPolygon, geomGeometryCollection:
		for _, part := range g.parts {
			collectUnionParts(part, pts, lines, polys)
		}
	}
}

func pointsNearEqual(a, b [2]float64) bool {
	return math.Abs(a[0]-b[0]) <= spatialUnionEps && math.Abs(a[1]-b[1]) <= spatialUnionEps
}

func lineStringsEqual(a, b [][2]float64) bool {
	if len(a) != len(b) {
		return false
	}
	fwd := true
	for i := range a {
		if !pointsNearEqual(a[i], b[i]) {
			fwd = false
			break
		}
	}
	if fwd {
		return true
	}
	for i := range a {
		if !pointsNearEqual(a[i], b[len(b)-1-i]) {
			return false
		}
	}
	return true
}

func buildUnionGeometry(srid uint32, pts [][2]float64, lines [][][2]float64, polys []*geometry) *geometry {
	dims := 0
	if len(pts) > 0 {
		dims++
	}
	if len(lines) > 0 {
		dims++
	}
	if len(polys) > 0 {
		dims++
	}
	if dims == 0 {
		return &geometry{kind: geomGeometryCollection, srid: srid}
	}
	if dims == 1 {
		switch {
		case len(pts) == 1:
			return &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{pts[0]}}
		case len(pts) > 1:
			parts := make([]*geometry, len(pts))
			for i, p := range pts {
				parts[i] = &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{p}}
			}
			return &geometry{kind: geomMultiPoint, srid: srid, parts: parts}
		case len(lines) == 1:
			return &geometry{kind: geomLineString, srid: srid, pts: lines[0]}
		case len(lines) > 1:
			parts := make([]*geometry, len(lines))
			for i, ln := range lines {
				parts[i] = &geometry{kind: geomLineString, srid: srid, pts: ln}
			}
			return &geometry{kind: geomMultiLineString, srid: srid, parts: parts}
		case len(polys) == 1:
			return &geometry{kind: geomPolygon, srid: srid, rings: polys[0].rings}
		default:
			parts := make([]*geometry, len(polys))
			for i, p := range polys {
				parts[i] = &geometry{kind: geomPolygon, srid: srid, rings: p.rings}
			}
			return &geometry{kind: geomMultiPolygon, srid: srid, parts: parts}
		}
	}

	var parts []*geometry
	for _, p := range pts {
		parts = append(parts, &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{p}})
	}
	for _, ln := range lines {
		parts = append(parts, &geometry{kind: geomLineString, srid: srid, pts: ln})
	}
	for _, p := range polys {
		parts = append(parts, &geometry{kind: geomPolygon, srid: srid, rings: p.rings})
	}
	return &geometry{kind: geomGeometryCollection, srid: srid, parts: parts}
}

// stIntersection implements MySQL 8.4's ST_Intersection(g1, g2) for Cartesian geometries.
func stIntersection(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("ST_INTERSECTION requires 2 arguments")
	}
	a, b, err := geomPair("ST_INTERSECTION", args)
	if err != nil || a == nil || b == nil {
		return nil, err
	}
	if geographicSRID(a.srid) {
		return nil, errSpatialNotSupported
	}
	return intersectGeometries(a, b).encode(), nil
}

// stDifference implements MySQL 8.4's ST_Difference(g1, g2) for Cartesian geometries.
func stDifference(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("ST_DIFFERENCE requires 2 arguments")
	}
	a, b, err := geomPair("ST_DIFFERENCE", args)
	if err != nil || a == nil || b == nil {
		return nil, err
	}
	if geographicSRID(a.srid) {
		return nil, errSpatialNotSupported
	}
	return differenceGeometries(a, b).encode(), nil
}

// stSymDifference implements MySQL 8.4's ST_SymDifference(g1, g2) for Cartesian geometries.
func stSymDifference(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("ST_SYMDIFFERENCE requires 2 arguments")
	}
	a, b, err := geomPair("ST_SYMDIFFERENCE", args)
	if err != nil || a == nil || b == nil {
		return nil, err
	}
	if geographicSRID(a.srid) {
		return nil, errSpatialNotSupported
	}
	d1 := differenceGeometries(a, b)
	d2 := differenceGeometries(b, a)
	return unionGeometries(d1, d2).encode(), nil
}

func unionGeometries(a, b *geometry) *geometry {
	if a.isEmpty() && b.isEmpty() {
		return &geometry{kind: geomGeometryCollection, srid: a.srid}
	}
	if a.isEmpty() {
		return b
	}
	if b.isEmpty() {
		return a
	}
	var pts [][2]float64
	var lines [][][2]float64
	var polys []*geometry
	collectUnionParts(a, &pts, &lines, &polys)
	collectUnionParts(b, &pts, &lines, &polys)
	return assembleDeduplicated(a.srid, pts, lines, polys)
}

func assembleDeduplicated(srid uint32, pts [][2]float64, lines [][][2]float64, polys []*geometry) *geometry {
	var keptPolys []*geometry
	for i, p := range polys {
		if p == nil || p.isEmpty() {
			continue
		}
		absorbed := false
		for j, other := range polys {
			if i == j || other == nil || other.isEmpty() {
				continue
			}
			if coversGeometry(other, p) {
				if !coversGeometry(p, other) || j < i {
					absorbed = true
					break
				}
			}
		}
		if !absorbed {
			keptPolys = append(keptPolys, p)
		}
	}

	var keptLines [][][2]float64
	for _, ln := range lines {
		if len(ln) < 2 {
			continue
		}
		lnGeom := &geometry{kind: geomLineString, srid: srid, pts: ln}
		covered := false
		for _, poly := range keptPolys {
			if coversGeometry(poly, lnGeom) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		dup := false
		for _, existing := range keptLines {
			if lineStringsEqual(existing, ln) {
				dup = true
				break
			}
		}
		if !dup {
			keptLines = append(keptLines, ln)
		}
	}

	var keptPts [][2]float64
	for _, pt := range pts {
		ptGeom := &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{pt}}
		covered := false
		for _, poly := range keptPolys {
			if coversGeometry(poly, ptGeom) {
				covered = true
				break
			}
		}
		if !covered {
			for _, ln := range keptLines {
				lnGeom := &geometry{kind: geomLineString, srid: srid, pts: ln}
				if coversGeometry(lnGeom, ptGeom) {
					covered = true
					break
				}
			}
		}
		if covered {
			continue
		}
		dup := false
		for _, existing := range keptPts {
			if pointsNearEqual(existing, pt) {
				dup = true
				break
			}
		}
		if !dup {
			keptPts = append(keptPts, pt)
		}
	}

	return buildUnionGeometry(srid, keptPts, keptLines, keptPolys)
}

func intersectGeometries(a, b *geometry) *geometry {
	if a.isEmpty() || b.isEmpty() || !intersectsGeometry(a, b) {
		return &geometry{kind: geomGeometryCollection, srid: a.srid}
	}
	var aPts, bPts [][2]float64
	var aLines, bLines [][][2]float64
	var aPolys, bPolys []*geometry
	collectUnionParts(a, &aPts, &aLines, &aPolys)
	collectUnionParts(b, &bPts, &bLines, &bPolys)

	var outPts [][2]float64
	var outLines [][][2]float64
	var outPolys []*geometry

	// 1. Points of a inside b, and points of b inside a.
	for _, pt := range aPts {
		if coversGeometry(b, &geometry{kind: geomPoint, srid: a.srid, pts: [][2]float64{pt}}) {
			outPts = append(outPts, pt)
		}
	}
	for _, pt := range bPts {
		if coversGeometry(a, &geometry{kind: geomPoint, srid: a.srid, pts: [][2]float64{pt}}) {
			outPts = append(outPts, pt)
		}
	}

	// 2. Line x Line intersections (crossing points + collinear overlaps).
	for _, la := range aLines {
		for _, lb := range bLines {
			for i := 0; i+1 < len(la); i++ {
				for j := 0; j+1 < len(lb); j++ {
					pt, seg, kind := segmentSegmentIntersection(la[i], la[i+1], lb[j], lb[j+1])
					switch kind {
					case 1:
						outPts = append(outPts, pt)
					case 2:
						outLines = append(outLines, seg)
					}
				}
			}
		}
	}

	// 3. Line x Polygon intersections (a lines against b polys, b lines against a polys).
	clipLinesAgainstPolys := func(lines [][][2]float64, polys []*geometry) {
		for _, ln := range lines {
			for _, poly := range polys {
				pts, segs := clipLineToPolygon(ln, poly)
				outPts = append(outPts, pts...)
				outLines = append(outLines, segs...)
			}
		}
	}
	clipLinesAgainstPolys(aLines, bPolys)
	clipLinesAgainstPolys(bLines, aPolys)

	// 4. Polygon x Polygon intersections.
	for _, pa := range aPolys {
		for _, pb := range bPolys {
			if !intersectsGeometry(pa, pb) {
				continue
			}
			switch {
			case coversGeometry(pa, pb):
				outPolys = append(outPolys, pb)
			case coversGeometry(pb, pa):
				outPolys = append(outPolys, pa)
			default:
				if clipped := clipConvexPolygons(pa, pb); clipped != nil {
					outPolys = append(outPolys, clipped)
				} else {
					// Boundary-only touch between polygons -> collect shared segments/points.
					pa.eachSegment(func(p1, p2 [2]float64) {
						pb.eachSegment(func(q1, q2 [2]float64) {
							pt, seg, kind := segmentSegmentIntersection(p1, p2, q1, q2)
							switch kind {
							case 1:
								outPts = append(outPts, pt)
							case 2:
								outLines = append(outLines, seg)
							}
						}, true)
					}, true)
				}
			}
		}
	}

	return assembleDeduplicated(a.srid, outPts, outLines, outPolys)
}

func differenceGeometries(a, b *geometry) *geometry {
	if a.isEmpty() {
		return &geometry{kind: geomGeometryCollection, srid: a.srid}
	}
	if b.isEmpty() || !intersectsGeometry(a, b) {
		return a
	}
	var aPts, bPts [][2]float64
	var aLines, bLines [][][2]float64
	var aPolys, bPolys []*geometry
	collectUnionParts(a, &aPts, &aLines, &aPolys)
	collectUnionParts(b, &bPts, &bLines, &bPolys)

	var outPts [][2]float64
	var outLines [][][2]float64
	var outPolys []*geometry

	// 1. Points of a not covered by b.
	for _, pt := range aPts {
		if !coversGeometry(b, &geometry{kind: geomPoint, srid: a.srid, pts: [][2]float64{pt}}) {
			outPts = append(outPts, pt)
		}
	}

	// 2. Lines of a minus lines and polygons of b.
	for _, ln := range aLines {
		for i := 0; i+1 < len(ln); i++ {
			rem := subtractFromSegment(ln[i], ln[i+1], bLines, bPolys)
			outLines = append(outLines, rem...)
		}
	}

	// 3. Polygons of a minus polygons of b.
	for _, pa := range aPolys {
		covered := false
		for _, pb := range bPolys {
			if coversGeometry(pb, pa) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		// If simple polygon(s) of b lie strictly inside pa, punch them as interior holes.
		rings := make([][][2]float64, len(pa.rings))
		copy(rings, pa.rings)
		for _, pb := range bPolys {
			if len(pb.rings) == 1 && coversGeometry(pa, pb) && !touchesGeometry(pa, pb) {
				rings = append(rings, pb.rings[0])
			}
		}
		outPolys = append(outPolys, &geometry{kind: geomPolygon, srid: a.srid, rings: rings})
	}

	return assembleDeduplicated(a.srid, outPts, outLines, outPolys)
}

// segmentSegmentIntersection computes the intersection of closed segments AB and CD.
// Returns kind=0 (none), kind=1 (single point pt), or kind=2 (collinear overlap segment).
func segmentSegmentIntersection(a, b, c, d [2]float64) (pt [2]float64, seg [][2]float64, kind int) {
	rx, ry := b[0]-a[0], b[1]-a[1]
	sx, sy := d[0]-c[0], d[1]-c[1]
	denom := rx*sy - ry*sx
	qpx, qpy := c[0]-a[0], c[1]-a[1]

	if math.Abs(denom) <= spatialUnionEps {
		// Parallel or collinear.
		if math.Abs(qpx*ry-qpy*rx) > spatialUnionEps {
			return pt, nil, 0
		}
		rr := rx*rx + ry*ry
		if rr <= spatialUnionEps {
			if onSegment(a, c, d) {
				return a, nil, 1
			}
			return pt, nil, 0
		}
		t0 := (qpx*rx + qpy*ry) / rr
		t1 := ((d[0]-a[0])*rx + (d[1]-a[1])*ry) / rr
		if t0 > t1 {
			t0, t1 = t1, t0
		}
		lo := math.Max(0, t0)
		hi := math.Min(1, t1)
		if hi < lo-spatialUnionEps {
			return pt, nil, 0
		}
		p0 := [2]float64{a[0] + lo*rx, a[1] + lo*ry}
		p1 := [2]float64{a[0] + hi*rx, a[1] + hi*ry}
		if pointsNearEqual(p0, p1) {
			return p0, nil, 1
		}
		return pt, [][2]float64{p0, p1}, 2
	}

	t := (qpx*sy - qpy*sx) / denom
	u := (qpx*ry - qpy*rx) / denom
	if t >= -spatialUnionEps && t <= 1+spatialUnionEps && u >= -spatialUnionEps && u <= 1+spatialUnionEps {
		if t < 0 {
			t = 0
		} else if t > 1 {
			t = 1
		}
		return [2]float64{a[0] + t*rx, a[1] + t*ry}, nil, 1
	}
	return pt, nil, 0
}

// clipLineToPolygon splits a linestring at polygon boundary intersections and
// returns sub-segments inside/on the polygon plus isolated boundary touch points.
func clipLineToPolygon(ln [][2]float64, poly *geometry) (pts [][2]float64, segs [][][2]float64) {
	for i := 0; i+1 < len(ln); i++ {
		a, b := ln[i], ln[i+1]
		ts := []float64{0, 1}
		rx, ry := b[0]-a[0], b[1]-a[1]
		rr := rx*rx + ry*ry
		poly.eachSegment(func(p, q [2]float64) {
			pt, seg, kind := segmentSegmentIntersection(a, b, p, q)
			if kind == 1 && rr > spatialUnionEps {
				t := ((pt[0]-a[0])*rx + (pt[1]-a[1])*ry) / rr
				if t >= 0 && t <= 1 {
					ts = append(ts, t)
				}
			} else if kind == 2 && rr > spatialUnionEps {
				for _, ep := range seg {
					t := ((ep[0]-a[0])*rx + (ep[1]-a[1])*ry) / rr
					if t >= 0 && t <= 1 {
						ts = append(ts, t)
					}
				}
			}
		}, true)
		sort.Float64s(ts)
		uniq := ts[:0]
		for _, t := range ts {
			if len(uniq) == 0 || t-uniq[len(uniq)-1] > spatialUnionEps {
				uniq = append(uniq, t)
			}
		}
		for k := 0; k+1 < len(uniq); k++ {
			t0, t1 := uniq[k], uniq[k+1]
			mid := [2]float64{a[0] + 0.5*(t0+t1)*rx, a[1] + 0.5*(t0+t1)*ry}
			if polygonLocation(mid, poly) != locOutside {
				p0 := [2]float64{a[0] + t0*rx, a[1] + t0*ry}
				p1 := [2]float64{a[0] + t1*rx, a[1] + t1*ry}
				if !pointsNearEqual(p0, p1) {
					segs = append(segs, [][2]float64{p0, p1})
				}
			}
		}
		for _, t := range uniq {
			p := [2]float64{a[0] + t*rx, a[1] + t*ry}
			if polygonLocation(p, poly) != locOutside {
				pts = append(pts, p)
			}
		}
	}
	return pts, segs
}

// subtractFromSegment removes collinear overlaps with bLines and interior parts
// inside bPolys from segment AB.
func subtractFromSegment(a, b [2]float64, bLines [][][2]float64, bPolys []*geometry) [][][2]float64 {
	rx, ry := b[0]-a[0], b[1]-a[1]
	rr := rx*rx + ry*ry
	if rr <= spatialUnionEps {
		return nil
	}
	type interval struct{ lo, hi float64 }
	var cut []interval

	for _, lb := range bLines {
		for j := 0; j+1 < len(lb); j++ {
			_, seg, kind := segmentSegmentIntersection(a, b, lb[j], lb[j+1])
			if kind == 2 {
				t0 := ((seg[0][0]-a[0])*rx + (seg[0][1]-a[1])*ry) / rr
				t1 := ((seg[1][0]-a[0])*rx + (seg[1][1]-a[1])*ry) / rr
				if t0 > t1 {
					t0, t1 = t1, t0
				}
				cut = append(cut, interval{math.Max(0, t0), math.Min(1, t1)})
			}
		}
	}
	for _, poly := range bPolys {
		_, segs := clipLineToPolygon([][2]float64{a, b}, poly)
		for _, seg := range segs {
			t0 := ((seg[0][0]-a[0])*rx + (seg[0][1]-a[1])*ry) / rr
			t1 := ((seg[1][0]-a[0])*rx + (seg[1][1]-a[1])*ry) / rr
			if t0 > t1 {
				t0, t1 = t1, t0
			}
			cut = append(cut, interval{math.Max(0, t0), math.Min(1, t1)})
		}
	}

	if len(cut) == 0 {
		return [][][2]float64{{a, b}}
	}
	sort.Slice(cut, func(i, j int) bool { return cut[i].lo < cut[j].lo })
	var merged []interval
	for _, iv := range cut {
		if iv.hi <= iv.lo+spatialUnionEps {
			continue
		}
		if len(merged) == 0 || iv.lo > merged[len(merged)-1].hi+spatialUnionEps {
			merged = append(merged, iv)
		} else if iv.hi > merged[len(merged)-1].hi {
			merged[len(merged)-1].hi = iv.hi
		}
	}
	var out [][][2]float64
	cur := 0.0
	for _, iv := range merged {
		if iv.lo > cur+spatialUnionEps {
			p0 := [2]float64{a[0] + cur*rx, a[1] + cur*ry}
			p1 := [2]float64{a[0] + iv.lo*rx, a[1] + iv.lo*ry}
			out = append(out, [][2]float64{p0, p1})
		}
		if iv.hi > cur {
			cur = iv.hi
		}
	}
	if 1.0 > cur+spatialUnionEps {
		p0 := [2]float64{a[0] + cur*rx, a[1] + cur*ry}
		out = append(out, [][2]float64{p0, b})
	}
	return out
}

// clipConvexPolygons computes the area intersection of two simple convex
// polygons using Sutherland-Hodgman clipping. Returns nil if the intersection
// has zero area (e.g. boundary touch only) or either polygon has holes.
func clipConvexPolygons(pa, pb *geometry) *geometry {
	if len(pa.rings) != 1 || len(pb.rings) != 1 {
		return nil
	}
	subj := openRing(pa.rings[0])
	clip := openRing(pb.rings[0])
	if len(subj) < 3 || len(clip) < 3 {
		return nil
	}
	// Ensure clip ring is counter-clockwise so "left of edge" is inside.
	if signedRingArea(clip) < 0 {
		for i, j := 0, len(clip)-1; i < j; i, j = i+1, j-1 {
			clip[i], clip[j] = clip[j], clip[i]
		}
	}
	output := subj
	for i := range clip {
		a := clip[i]
		b := clip[(i+1)%len(clip)]
		input := output
		output = nil
		if len(input) == 0 {
			break
		}
		s := input[len(input)-1]
		for _, e := range input {
			eIn := cross2D(a, b, e) >= -spatialUnionEps
			sIn := cross2D(a, b, s) >= -spatialUnionEps
			if eIn {
				if !sIn {
					output = append(output, lineLineIntersect(s, e, a, b))
				}
				output = append(output, e)
			} else if sIn {
				output = append(output, lineLineIntersect(s, e, a, b))
			}
			s = e
		}
	}
	if len(output) < 3 {
		return nil
	}
	// Remove near-duplicate consecutive vertices and close the ring.
	var ring [][2]float64
	for _, p := range output {
		if len(ring) == 0 || !pointsNearEqual(ring[len(ring)-1], p) {
			ring = append(ring, p)
		}
	}
	if len(ring) >= 2 && pointsNearEqual(ring[0], ring[len(ring)-1]) {
		ring = ring[:len(ring)-1]
	}
	if len(ring) < 3 {
		return nil
	}
	closed := append(ring, ring[0])
	if ringArea(closed) <= spatialUnionEps {
		return nil
	}
	return &geometry{kind: geomPolygon, srid: pa.srid, rings: [][][2]float64{closed}}
}

func openRing(r [][2]float64) [][2]float64 {
	if len(r) >= 2 && pointsNearEqual(r[0], r[len(r)-1]) {
		return append([][2]float64(nil), r[:len(r)-1]...)
	}
	return append([][2]float64(nil), r...)
}

func signedRingArea(pts [][2]float64) float64 {
	var sum float64
	for i := range pts {
		j := (i + 1) % len(pts)
		sum += pts[i][0]*pts[j][1] - pts[j][0]*pts[i][1]
	}
	return 0.5 * sum
}

func cross2D(a, b, c [2]float64) float64 {
	return (b[0]-a[0])*(c[1]-a[1]) - (b[1]-a[1])*(c[0]-a[0])
}

func lineLineIntersect(p1, p2, p3, p4 [2]float64) [2]float64 {
	x1, y1 := p1[0], p1[1]
	x2, y2 := p2[0], p2[1]
	x3, y3 := p3[0], p3[1]
	x4, y4 := p4[0], p4[1]
	denom := (x1-x2)*(y3-y4) - (y1-y2)*(x3-x4)
	if math.Abs(denom) <= spatialUnionEps {
		return p1
	}
	t := ((x1-x3)*(y3-y4) - (y1-y3)*(x3-x4)) / denom
	return [2]float64{x1 + t*(x2-x1), y1 + t*(y2-y1)}
}
