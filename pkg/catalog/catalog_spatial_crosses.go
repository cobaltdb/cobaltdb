package catalog

import "sort"

func init() {
	scalarFunctionHandlers["ST_CROSSES"] = stCrossesOverlaps("ST_CROSSES", crossesGeometry)
	scalarFunctionHandlers["ST_OVERLAPS"] = stCrossesOverlaps("ST_OVERLAPS", overlapsGeometry)
}

// geometryDimension is the largest dimension of g's members (0 points, 1
// lines, 2 polygons; -1 when empty).
func geometryDimension(g *geometry) int {
	switch g.kind {
	case geomPoint, geomMultiPoint:
		if g.kind == geomMultiPoint && len(g.parts) == 0 {
			return -1
		}
		return 0
	case geomLineString, geomMultiLineString:
		if g.kind == geomMultiLineString && len(g.parts) == 0 {
			return -1
		}
		return 1
	case geomPolygon, geomMultiPolygon:
		if g.kind == geomMultiPolygon && len(g.parts) == 0 {
			return -1
		}
		return 2
	}
	d := -1
	for _, p := range g.parts {
		if pd := geometryDimension(p); pd > d {
			d = pd
		}
	}
	return d
}

// stCrossesOverlaps runs ST_Crosses / ST_Overlaps, which MySQL answers
// with NULL for an empty argument and for dimension pairs the relation is
// not defined for (rel's ok false).
func stCrossesOverlaps(fn string, rel func(a, b *geometry, da, db int) (bool, bool)) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		a, b, err := geomPair(fn, args)
		if a == nil || b == nil || err != nil {
			return nil, err
		}
		da, db := geometryDimension(a), geometryDimension(b)
		if da < 0 || db < 0 {
			return nil, nil
		}
		v, ok := rel(a, b, da, db)
		if !ok {
			return nil, nil
		}
		return boolInt(v), nil
	}
}

// geometryLines lists the vertex lists of g's lines.
func geometryLines(g *geometry) [][][2]float64 {
	var out [][][2]float64
	var walk func(*geometry)
	walk = func(x *geometry) {
		if x.kind == geomLineString {
			out = append(out, x.pts)
		}
		for _, p := range x.parts {
			walk(p)
		}
	}
	walk(g)
	return out
}

// lineBoundary is the boundary of a set of lines: the endpoints met an odd
// number of times (closed lines have none), OGC's mod-2 rule.
func lineBoundary(lines [][][2]float64) map[[2]float64]bool {
	count := map[[2]float64]int{}
	for _, l := range lines {
		if len(l) < 2 || l[0] == l[len(l)-1] {
			continue
		}
		count[l[0]]++
		count[l[len(l)-1]]++
	}
	out := map[[2]float64]bool{}
	for p, n := range count {
		if n%2 == 1 {
			out[p] = true
		}
	}
	return out
}

// pointLocationOGC places p in b's interior, boundary or exterior with a
// line's boundary being its odd endpoints.
func pointLocationOGC(p [2]float64, b *geometry, fb *flatGeometry, dim int) int {
	if dim == 1 {
		if lineBoundary(geometryLines(b))[p] {
			return locBoundary
		}
	}
	return location(p, fb)
}

// collinearOverlap reports two segments sharing a piece of positive length.
func collinearOverlap(a, b, c, d [2]float64) bool {
	if cross2(a, b, c) != 0 || cross2(a, b, d) != 0 || a == b || c == d {
		return false
	}
	axis := 0
	if b[0] == a[0] {
		axis = 1
	}
	lo1, hi1 := minMax(a[axis], b[axis])
	lo2, hi2 := minMax(c[axis], d[axis])
	return hi1 > lo2 && hi2 > lo1
}

func minMax(x, y float64) (float64, float64) {
	if x < y {
		return x, y
	}
	return y, x
}

// linesShareLength reports lines with a common piece of positive length.
func linesShareLength(la, lb [][][2]float64) bool {
	for _, p := range la {
		for _, q := range lb {
			for i := 1; i < len(p); i++ {
				for j := 1; j < len(q); j++ {
					if collinearOverlap(p[i-1], p[i], q[j-1], q[j]) {
						return true
					}
				}
			}
		}
	}
	return false
}

// crossesGeometry is ST_Crosses: points against a line or an area (some in
// its interior, some outside), a line against an area (its interior meets
// the area's interior and exterior), two lines whose interiors meet in
// points only. Other pairs are NULL.
func crossesGeometry(a, b *geometry, da, db int) (bool, bool) {
	if da > db || (da == db && da != 1) {
		return false, false
	}
	switch {
	case da == 0:
		fb := b.flatten()
		in, out := false, false
		for _, p := range a.flatten().points {
			switch pointLocationOGC(p, b, fb, db) {
			case locInside:
				in = true
			case locOutside:
				out = true
			}
		}
		return in && out, true
	case db == 2:
		in, out := linePiecesAgainstArea(geometryLines(a), b.flatten())
		return in && out, true
	}
	la, lb := geometryLines(a), geometryLines(b)
	if linesShareLength(la, lb) {
		return false, true
	}
	ba, bb := lineBoundary(la), lineBoundary(lb)
	for _, p := range la {
		for _, q := range lb {
			for i := 1; i < len(p); i++ {
				for j := 1; j < len(q); j++ {
					a0, a1, b0, b1 := p[i-1], p[i], q[j-1], q[j]
					if segmentsCross(a0, a1, b0, b1) {
						return true, true
					}
					for _, c := range [][2]float64{a0, a1, b0, b1} {
						if onSegment(c, a0, a1) && onSegment(c, b0, b1) && !ba[c] && !bb[c] {
							return true, true
						}
					}
				}
			}
		}
	}
	return false, true
}

// overlapsGeometry is ST_Overlaps of two geometries of one dimension:
// they share interior points forming a set of that dimension and neither
// covers the other. Pairs of different dimensions are NULL.
func overlapsGeometry(a, b *geometry, da, db int) (bool, bool) {
	if da != db {
		return false, false
	}
	switch da {
	case 0:
		pa, pb := map[[2]float64]bool{}, map[[2]float64]bool{}
		for _, p := range a.flatten().points {
			pa[p] = true
		}
		for _, p := range b.flatten().points {
			pb[p] = true
		}
		common, onlyA, onlyB := false, false, false
		for p := range pa {
			if pb[p] {
				common = true
			} else {
				onlyA = true
			}
		}
		for p := range pb {
			if !pa[p] {
				onlyB = true
			}
		}
		return common && onlyA && onlyB, true
	case 1:
		if !linesShareLength(geometryLines(a), geometryLines(b)) {
			return false, true
		}
	default:
		if !intersectsGeometry(a, b) || touchesGeometry(a, b) {
			return false, true
		}
	}
	return !coversGeometry(a, b) && !coversGeometry(b, a), true
}

// linePiecesAgainstArea splits the lines at every crossing with the area's
// ring edges and reports whether some piece lies in the area's interior
// and some in its exterior (a hole counts as exterior).
func linePiecesAgainstArea(lines [][][2]float64, area *flatGeometry) (in, out bool) {
	for _, l := range lines {
		for i := 1; i < len(l); i++ {
			p0, p1 := l[i-1], l[i]
			cuts := []float64{0, 1}
			for _, e := range area.segments {
				if t, ok := segmentParam(p0, p1, e[0], e[1]); ok {
					cuts = append(cuts, t)
				}
				for _, v := range e {
					if onSegment(v, p0, p1) {
						cuts = append(cuts, projectParam(p0, p1, v))
					}
				}
			}
			sort.Float64s(cuts)
			for k := 1; k < len(cuts); k++ {
				if cuts[k] <= cuts[k-1] {
					continue
				}
				t := (cuts[k-1] + cuts[k]) / 2
				mid := [2]float64{p0[0] + t*(p1[0]-p0[0]), p0[1] + t*(p1[1]-p0[1])}
				switch location(mid, area) {
				case locInside:
					in = true
				case locOutside:
					out = true
				}
			}
		}
	}
	return in, out
}

// segmentParam is where segment ab properly crosses cd, as a fraction of ab.
func segmentParam(a, b, c, d [2]float64) (float64, bool) {
	if !segmentsCross(a, b, c, d) {
		return 0, false
	}
	den := (b[0]-a[0])*(d[1]-c[1]) - (b[1]-a[1])*(d[0]-c[0])
	if den == 0 {
		return 0, false
	}
	return ((c[0]-a[0])*(d[1]-c[1]) - (c[1]-a[1])*(d[0]-c[0])) / den, true
}

// projectParam is p's fraction along ab (p on the segment).
func projectParam(a, b, p [2]float64) float64 {
	dx, dy := b[0]-a[0], b[1]-a[1]
	if l := dx*dx + dy*dy; l > 0 {
		return ((p[0]-a[0])*dx + (p[1]-a[1])*dy) / l
	}
	return 0
}
