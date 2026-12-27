package catalog

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strings"
	"sync"
)

// More of MySQL's spatial functions, each following MySQL 8.4 (Boost
// Geometry) exactly where the output is visible: ST_SwapXY, ST_Validate,
// ST_ConvexHull (counter-clockwise from the lowest-leftmost point; a
// degenerate hull is a POINT or LINESTRING), ST_Simplify (Douglas-Peucker;
// a ring starts at the vertex farthest from its first one, as Boost
// rotates it), ST_IsSimple, and ST_Buffer of a point with
// ST_Buffer_Strategy's point_circle (32 points by default) or
// point_square. Buffers of lines and polygons, and the set operations
// (ST_Union, ST_Intersection, ...), are not implemented: they report
// errSpatialNotSupported rather than a wrong shape.

func init() {
	h := scalarFunctionHandlers
	h["ST_SWAPXY"] = geomUnary("ST_SWAPXY", func(g *geometry) (interface{}, error) {
		return g.mapPoints(swapAxes).encode(), nil
	})
	h["ST_VALIDATE"] = geomUnary("ST_VALIDATE", func(g *geometry) (interface{}, error) {
		if !g.simpleRings() {
			return nil, nil
		}
		return g.encode(), nil
	})
	h["ST_CONVEXHULL"] = geomUnary("ST_CONVEXHULL", func(g *geometry) (interface{}, error) {
		if g.isEmpty() {
			return g.encode(), nil
		}
		var pts [][2]float64
		g.eachPoint(func(p [2]float64) { pts = append(pts, p) })
		return convexHull(pts, g.srid).encode(), nil
	})
	h["ST_SIMPLIFY"] = stSimplify
	h["ST_ISSIMPLE"] = geomUnary("ST_ISSIMPLE", func(g *geometry) (interface{}, error) {
		return boolInt(g.simple()), nil
	})
	h["ST_BUFFER_STRATEGY"] = stBufferStrategy
	h["ST_BUFFER"] = stBuffer
}

func cross2(o, a, b [2]float64) float64 {
	return (a[0]-o[0])*(b[1]-o[1]) - (a[1]-o[1])*(b[0]-o[0])
}

// convexHull is Andrew's monotone chain: a counter-clockwise ring from
// the lowest-leftmost point, collinear points dropped.
func convexHull(pts [][2]float64, srid uint32) *geometry {
	sort.Slice(pts, func(i, j int) bool {
		if pts[i][0] != pts[j][0] {
			return pts[i][0] < pts[j][0]
		}
		return pts[i][1] < pts[j][1]
	})
	uniq := pts[:0]
	for i, p := range pts {
		if i == 0 || p != pts[i-1] {
			uniq = append(uniq, p)
		}
	}
	pts = uniq
	if len(pts) == 1 {
		return &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{pts[0]}}
	}
	var lower, upper [][2]float64
	for _, p := range pts {
		for len(lower) >= 2 && cross2(lower[len(lower)-2], lower[len(lower)-1], p) <= 0 {
			lower = lower[:len(lower)-1]
		}
		lower = append(lower, p)
	}
	for i := len(pts) - 1; i >= 0; i-- {
		p := pts[i]
		for len(upper) >= 2 && cross2(upper[len(upper)-2], upper[len(upper)-1], p) <= 0 {
			upper = upper[:len(upper)-1]
		}
		upper = append(upper, p)
	}
	hull := append(lower[:len(lower)-1], upper[:len(upper)-1]...)
	if len(hull) < 3 {
		// Collinear: the segment between the extreme points.
		return &geometry{kind: geomLineString, srid: srid, pts: [][2]float64{pts[0], pts[len(pts)-1]}}
	}
	ring := append(hull, hull[0])
	return &geometry{kind: geomPolygon, srid: srid, rings: [][][2]float64{ring}}
}

// segmentDistance is the distance from p to segment a-b.
func segmentDistance(p, a, b [2]float64) float64 {
	dx, dy := b[0]-a[0], b[1]-a[1]
	if dx == 0 && dy == 0 {
		return math.Hypot(p[0]-a[0], p[1]-a[1])
	}
	t := ((p[0]-a[0])*dx + (p[1]-a[1])*dy) / (dx*dx + dy*dy)
	t = math.Max(0, math.Min(1, t))
	return math.Hypot(p[0]-(a[0]+t*dx), p[1]-(a[1]+t*dy))
}

// douglasPeucker keeps the end points and every point farther than tol
// from the simplified line.
func douglasPeucker(pts [][2]float64, tol float64) [][2]float64 {
	if len(pts) <= 2 {
		return append([][2]float64(nil), pts...)
	}
	keep := make([]bool, len(pts))
	keep[0], keep[len(pts)-1] = true, true
	var rec func(lo, hi int)
	rec = func(lo, hi int) {
		if hi <= lo+1 {
			return
		}
		best, at := -1.0, -1
		for i := lo + 1; i < hi; i++ {
			if d := segmentDistance(pts[i], pts[lo], pts[hi]); d > best {
				best, at = d, i
			}
		}
		if best > tol {
			keep[at] = true
			rec(lo, at)
			rec(at, hi)
		}
	}
	rec(0, len(pts)-1)
	var out [][2]float64
	for i, k := range keep {
		if k {
			out = append(out, pts[i])
		}
	}
	return out
}

// simplifyRing simplifies a closed ring as Boost does: rotated to start at
// the vertex farthest from its first one, then Douglas-Peucker.
func simplifyRing(r [][2]float64, tol float64) [][2]float64 {
	if len(r) < 4 {
		return append([][2]float64(nil), r...)
	}
	open := r[:len(r)-1]
	far, at := -1.0, 0
	for i, p := range open {
		if d := math.Hypot(p[0]-open[0][0], p[1]-open[0][1]); d > far {
			far, at = d, i
		}
	}
	rot := append(append([][2]float64(nil), open[at:]...), open[:at]...)
	rot = append(rot, rot[0])
	return douglasPeucker(rot, tol)
}

func (g *geometry) simplify(tol float64) *geometry {
	out := &geometry{kind: g.kind, srid: g.srid}
	switch g.kind {
	case geomPoint:
		out.pts = g.pts
	case geomLineString:
		out.pts = douglasPeucker(g.pts, tol)
	case geomPolygon:
		for _, r := range g.rings {
			out.rings = append(out.rings, simplifyRing(r, tol))
		}
	}
	for _, part := range g.parts {
		out.parts = append(out.parts, part.simplify(tol))
	}
	return out
}

func stSimplify(args []interface{}) (interface{}, error) {
	const fn = "ST_SIMPLIFY"
	if len(args) != 2 {
		return nil, fmt.Errorf("%s requires 2 arguments", fn)
	}
	g, err := geomArg(fn, args[0])
	if g == nil || err != nil || args[1] == nil {
		return nil, err
	}
	if geographicSRID(g.srid) {
		return nil, errSpatialNotSupported
	}
	tol, ok := toFloat64(arithmeticOperand(args[1]))
	if !ok || tol <= 0 {
		return nil, fmt.Errorf("Invalid GIS data provided to function st_simplify.") //nolint:staticcheck // MySQL's message (3037)
	}
	return g.simplify(tol).encode(), nil
}

// simple reports ST_IsSimple: no repeated point in a MULTIPOINT, no line
// that crosses or touches itself except a closed line at its ends, and
// valid polygons.
func (g *geometry) simple() bool {
	switch g.kind {
	case geomPoint:
		return true
	case geomMultiPoint:
		seen := map[[2]float64]bool{}
		for _, part := range g.parts {
			if seen[part.pts[0]] {
				return false
			}
			seen[part.pts[0]] = true
		}
		return true
	case geomLineString:
		return lineSimple(g.pts)
	case geomPolygon:
		return g.simpleRings()
	}
	for _, part := range g.parts {
		if !part.simple() {
			return false
		}
	}
	return true
}

// lineSimple reports a line that meets itself nowhere but at a closed
// line's end points.
func lineSimple(pts [][2]float64) bool {
	n := len(pts) - 1 // segments
	closed := n >= 2 && pts[0] == pts[n]
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			a, b, c, d := pts[i], pts[i+1], pts[j], pts[j+1]
			if j == i+1 {
				// Adjacent segments share b; they must not fold back.
				if cross2(a, b, d) == 0 && (d[0]-b[0])*(a[0]-b[0])+(d[1]-b[1])*(a[1]-b[1]) > 0 {
					return false
				}
				continue
			}
			if closed && i == 0 && j == n-1 {
				continue // the closing segment meets the first at the start
			}
			if segmentsTouch(a, b, c, d) {
				return false
			}
		}
	}
	return true
}

// segmentsTouch reports two segments that share any point.
func segmentsTouch(a, b, c, d [2]float64) bool {
	if segmentsCross(a, b, c, d) {
		return true
	}
	return segmentDistance(a, c, d) == 0 || segmentDistance(b, c, d) == 0 ||
		segmentDistance(c, a, b) == 0 || segmentDistance(d, a, b) == 0
}

// MySQL's buffer strategy codes (ST_Buffer_Strategy's first four bytes).
const (
	bufferEndRound    = 1
	bufferEndFlat     = 2
	bufferJoinRound   = 3
	bufferJoinMiter   = 4
	bufferPointCircle = 5
	bufferPointSquare = 6
)

// maxBufferPoints is the most points per circle a strategy may ask for.
const maxBufferPoints = 65536

// stBufferStrategy is ST_Buffer_Strategy: a little-endian code and, but
// for flat ends and square points, a double parameter.
func stBufferStrategy(args []interface{}) (interface{}, error) {
	if len(args) < 1 || len(args) > 2 || args[0] == nil {
		return nil, nil
	}
	name, _ := toString(args[0])
	codes := map[string]uint32{"end_round": bufferEndRound, "end_flat": bufferEndFlat, "join_round": bufferJoinRound,
		"join_miter": bufferJoinMiter, "point_circle": bufferPointCircle, "point_square": bufferPointSquare}
	code, ok := codes[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return nil, fmt.Errorf("Incorrect arguments to st_buffer_strategy") //nolint:staticcheck // MySQL's message (1210)
	}
	buf := make([]byte, 4, 12)
	binary.LittleEndian.PutUint32(buf, code)
	takesValue := code != bufferEndFlat && code != bufferPointSquare
	if takesValue != (len(args) == 2) {
		return nil, fmt.Errorf("Incorrect arguments to st_buffer_strategy") //nolint:staticcheck // MySQL's message (1210)
	}
	v := 0.0 // a strategy without a value still carries 8 zero bytes
	if takesValue {
		if args[1] == nil {
			return nil, nil
		}
		var ok bool
		if v, ok = toFloat64(arithmeticOperand(args[1])); !ok || v <= 0 {
			return nil, fmt.Errorf("Incorrect arguments to st_buffer_strategy") //nolint:staticcheck // MySQL's message (1210)
		}
		if code != bufferJoinMiter && v > maxBufferPoints {
			return nil, fmt.Errorf("Parameter points_per_circle exceeds the maximum number of points in a geometry (%d) in function st_buffer_strategy.", maxBufferPoints) //nolint:staticcheck // MySQL's message (3134)
		}
	}
	buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(v))
	return string(buf), nil
}

// stBuffer is ST_Buffer. A point's buffer is a circle of point_circle's
// points (32 by default) or a square, counter-clockwise from the point at
// angle 0, as MySQL reverses Boost's clockwise ring; other geometries go
// through bufferGeometry. A distance of 0 is the geometry itself.
func stBuffer(args []interface{}) (interface{}, error) {
	const fn = "ST_BUFFER"
	if len(args) < 2 || len(args) > 5 {
		return nil, fmt.Errorf("%s requires 2 to 5 arguments", fn)
	}
	for _, a := range args {
		if a == nil {
			return nil, nil
		}
	}
	g, err := geomArg(fn, args[0])
	if g == nil || err != nil {
		return nil, err
	}
	d, ok := toFloat64(arithmeticOperand(args[1]))
	if !ok {
		return nil, errInvalidGIS(fn)
	}
	s, err := readBufferStrategies(args[2:])
	if err != nil {
		return nil, err
	}
	if geographicSRID(g.srid) {
		if g.kind == geomPoint {
			return nil, errSpatialNotSupported
		}
		return nil, fmt.Errorf("st_buffer(%s) has not been implemented for geographic spatial reference systems.", geometryTypeName(g.kind)) //nolint:staticcheck // MySQL's message (3618)
	}
	if err := checkBufferArguments(g, s, d); err != nil {
		return nil, err
	}
	if g.isEmpty() {
		return (&geometry{kind: geomGeometryCollection, srid: g.srid}).encode(), nil
	}
	if d == 0 {
		return g.encode(), nil
	}
	if g.kind != geomPoint {
		return bufferGeometry(g, d, s).encode(), nil
	}
	x, y := g.pts[0][0], g.pts[0][1]
	var cw [][2]float64 // Boost's clockwise ring
	if s.pointCircle {
		for _, u := range unitCircle(s.pointCount) {
			cw = append(cw, [2]float64{x + d*u[0], y + d*u[1]})
		}
	} else {
		cw = [][2]float64{{x - d, y - d}, {x - d, y + d}, {x + d, y + d}, {x + d, y - d}}
	}
	ring := [][2]float64{cw[0]}
	for i := len(cw) - 1; i >= 1; i-- {
		ring = append(ring, cw[i])
	}
	ring = append(ring, cw[0])
	return (&geometry{kind: geomPolygon, srid: g.srid, rings: [][][2]float64{ring}}).encode(), nil
}

// unitCircles caches unitCircle by point count.
var unitCircles sync.Map // int -> [][2]float64

// unitCircle is Boost's point_circle of n points on the unit circle,
// clockwise from angle 0 (angles decreasing by 2*pi/n), with correctly
// rounded coordinates; computed once per n, since a buffer is often
// evaluated per row.
func unitCircle(n int) [][2]float64 {
	if v, ok := unitCircles.Load(n); ok {
		return v.([][2]float64)
	}
	out := make([][2]float64, n)
	diff := 2 * math.Pi / float64(n)
	a := 0.0
	for i := 0; i < n; i++ {
		c, sn := preciseCosSin(a)
		out[i] = [2]float64{c, sn}
		a -= diff
	}
	unitCircles.Store(n, out)
	return out
}

// piBig is pi to 64 digits, enough to reduce a float64 angle exactly.
var piBig, _ = new(big.Float).SetPrec(256).SetString("3.141592653589793238462643383279502884197169399375105820974944592307816406286")

// preciseCosSin is the correctly rounded cosine and sine of a, as glibc
// (MySQL's libm) gives them: Go's math.Cos is off by a few units in the
// last place near its zeros (cos(pi/2) is 6.123233995736757e-17, glibc's
// 6.123233995736766e-17), which showed in ST_Buffer's coordinates. The
// angle is reduced by pi/2 in 256-bit arithmetic and the Taylor series
// summed there.
func preciseCosSin(a float64) (float64, float64) {
	const prec = 256
	x := new(big.Float).SetPrec(prec).SetFloat64(a)
	halfPi := new(big.Float).SetPrec(prec).Quo(piBig, big.NewFloat(2))
	q := new(big.Float).SetPrec(prec).Quo(x, halfPi)
	qf, _ := q.Float64()
	k := math.Round(qf)
	r := new(big.Float).SetPrec(prec).Sub(x, new(big.Float).SetPrec(prec).Mul(halfPi, new(big.Float).SetPrec(prec).SetFloat64(k)))
	// Taylor series of cos r and sin r, |r| <= pi/4.
	r2 := new(big.Float).SetPrec(prec).Mul(r, r)
	cosR := new(big.Float).SetPrec(prec).SetFloat64(1)
	sinR := new(big.Float).SetPrec(prec).Set(r)
	termC := new(big.Float).SetPrec(prec).SetFloat64(1)
	termS := new(big.Float).SetPrec(prec).Set(r)
	for n := 1; n < 40; n++ {
		termC.Mul(termC, r2)
		termC.Quo(termC, new(big.Float).SetPrec(prec).SetInt64(int64((2*n-1)*(2*n))))
		termC.Neg(termC)
		cosR.Add(cosR, termC)
		termS.Mul(termS, r2)
		termS.Quo(termS, new(big.Float).SetPrec(prec).SetInt64(int64((2*n)*(2*n+1))))
		termS.Neg(termS)
		sinR.Add(sinR, termS)
	}
	c, _ := cosR.Float64()
	sn, _ := sinR.Float64()
	switch ((int64(k) % 4) + 4) % 4 {
	case 1:
		c, sn = -sn, c
	case 2:
		c, sn = -c, -sn
	case 3:
		c, sn = sn, -c
	}
	return c, sn
}

func init() {
	h := scalarFunctionHandlers
	h["MBROVERLAPS"] = stMBROverlaps
	h["ST_LINEINTERPOLATEPOINT"] = stLineInterpolate("ST_LINEINTERPOLATEPOINT", false)
	h["ST_LINEINTERPOLATEPOINTS"] = stLineInterpolate("ST_LINEINTERPOLATEPOINTS", true)
	h["ST_POINTATDISTANCE"] = stPointAtDistance
	h["ST_FRECHETDISTANCE"] = stFrechetDistance
	h["ST_HAUSDORFFDISTANCE"] = stHausdorffDistance
}

// errDistanceRange is MySQL's 1690 for a distance or fraction past a line.
func errDistanceRange(fn string) error {
	return fmt.Errorf("Distance value is out of range in '%s'", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (1690)
}

// errNotImplementedCartesian is MySQL's 3704 for an argument type pair a
// function has no algorithm for.
func errNotImplementedCartesian(fn string, a, b *geometry) error {
	return fmt.Errorf("%s(%s, %s) has not been implemented for Cartesian spatial reference systems.", strings.ToLower(fn), geometryTypeName(a.kind), geometryTypeName(b.kind)) //nolint:staticcheck // MySQL's message (3704)
}

// stMBROverlaps is MBROverlaps: Boost's box/box overlaps (the boxes'
// ranges overlap in every axis and neither box is within the other), where
// an axis a box is flat in needs its coordinate strictly inside the other
// box's range, or equal to it when that one is flat too.
func stMBROverlaps(args []interface{}) (interface{}, error) {
	a, b, err := geomPair2("MBROVERLAPS", args)
	if a == nil || b == nil || err != nil {
		return nil, err
	}
	if a.isEmpty() || b.isEmpty() {
		return nil, nil
	}
	ba, bb := a.bounds(), b.bounds()
	aInB, bInA := true, true
	for axis := 0; axis < 2; axis++ {
		lo1, hi1, lo2, hi2 := ba[axis], ba[axis+2], bb[axis], bb[axis+2]
		var meet bool
		switch {
		case lo1 == hi1 && lo2 == hi2:
			meet = lo1 == lo2
		case lo1 == hi1:
			meet = lo2 < lo1 && lo1 < hi2
		case lo2 == hi2:
			meet = lo1 < lo2 && lo2 < hi1
		default:
			meet = hi1 > lo2 && lo1 < hi2
		}
		if !meet {
			return int64(0), nil
		}
		if lo1 < lo2 || hi1 > hi2 {
			aInB = false
		}
		if lo2 < lo1 || hi2 > hi1 {
			bInA = false
		}
	}
	return boolInt(!aInB && !bInA), nil
}

// lineVertices is a LINESTRING argument's points (3516 for another type).
func lineVertices(fn string, g *geometry) ([][2]float64, error) {
	if g.kind != geomLineString {
		return nil, fmt.Errorf("LINESTRING value is a geometry of unexpected type %s in %s.", geometryTypeName(g.kind), strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3516)
	}
	return g.pts, nil
}

// segmentLength is Boost's Pythagoras distance (sqrt of the summed
// squares, not math.Hypot, whose last bit can differ).
func segmentLength(a, b [2]float64) float64 {
	dx, dy := b[0]-a[0], b[1]-a[1]
	return math.Sqrt(dx*dx + dy*dy)
}

// interpolateAlong is Boost's line_interpolate: the point at distance
// first along the line, then (step > 0) every step further. Each point is
// placed from the previous one (or the segment's start) at
// t = (target - walked) / (segment end distance - walked), as Boost does, so
// the repeated points carry its rounding.
func interpolateAlong(pts [][2]float64, first, step float64, length float64) [][2]float64 {
	if first <= 0 {
		return [][2]float64{pts[0]}
	}
	if first >= length {
		return [][2]float64{pts[len(pts)-1]}
	}
	var out [][2]float64
	prev, target := 0.0, first
	for i := 1; i < len(pts); i++ {
		start := pts[i-1]
		cur := prev + segmentLength(pts[i-1], pts[i])
		for cur >= target {
			t := (target - prev) / (cur - prev)
			// Boost's convex combination, p0*(1-t) + p1*t, for its rounding.
			p := [2]float64{start[0]*(1-t) + pts[i][0]*t, start[1]*(1-t) + pts[i][1]*t}
			out = append(out, p)
			if step == 0 {
				return out
			}
			start, prev = p, target
			target += step
		}
		prev = cur
	}
	return out
}

func lineLength(pts [][2]float64) float64 {
	total := 0.0
	for i := 1; i < len(pts); i++ {
		total += segmentLength(pts[i-1], pts[i])
	}
	return total
}

// stLineInterpolate is ST_LineInterpolatePoint (the point at a fraction
// of the line's length) and ST_LineInterpolatePoints (a MULTIPOINT of the
// points at every multiple of it).
func stLineInterpolate(fn string, many bool) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("%s requires 2 arguments", fn)
		}
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil || args[1] == nil {
			return nil, err
		}
		pts, err := lineVertices(fn, g)
		if err != nil {
			return nil, err
		}
		if geographicSRID(g.srid) {
			return nil, errSpatialNotSupported
		}
		f, ok := toFloat64(arithmeticOperand(args[1]))
		if !ok || f < 0 || f > 1 {
			return nil, errDistanceRange(fn)
		}
		length := lineLength(pts)
		d := f * length
		if !many {
			return (&geometry{kind: geomPoint, srid: g.srid, pts: interpolateAlong(pts, d, 0, length)}).encode(), nil
		}
		out := &geometry{kind: geomMultiPoint, srid: g.srid}
		for _, p := range interpolateAlong(pts, d, d, length) {
			out.parts = append(out.parts, &geometry{kind: geomPoint, srid: g.srid, pts: [][2]float64{p}})
		}
		return out.encode(), nil
	}
}

// stPointAtDistance is the point at a distance along a line.
func stPointAtDistance(args []interface{}) (interface{}, error) {
	const fn = "ST_POINTATDISTANCE"
	if len(args) != 2 {
		return nil, fmt.Errorf("%s requires 2 arguments", fn)
	}
	g, err := geomArg(fn, args[0])
	if g == nil || err != nil || args[1] == nil {
		return nil, err
	}
	pts, err := lineVertices(fn, g)
	if err != nil {
		return nil, err
	}
	if geographicSRID(g.srid) {
		return nil, errSpatialNotSupported
	}
	d, ok := toFloat64(arithmeticOperand(args[1]))
	length := lineLength(pts)
	if !ok || d < 0 || d > length {
		return nil, errDistanceRange(fn)
	}
	return (&geometry{kind: geomPoint, srid: g.srid, pts: interpolateAlong(pts, d, 0, length)}).encode(), nil
}

// discreteFrechet is the discrete Frechet distance of two vertex lists.
func discreteFrechet(p, q [][2]float64, dist func(a, b [2]float64) float64) float64 {
	ca := make([][]float64, len(p))
	for i := range ca {
		ca[i] = make([]float64, len(q))
		for j := range q {
			d := dist(p[i], q[j])
			switch {
			case i == 0 && j == 0:
				ca[i][j] = d
			case i == 0:
				ca[i][j] = math.Max(ca[i][j-1], d)
			case j == 0:
				ca[i][j] = math.Max(ca[i-1][j], d)
			default:
				ca[i][j] = math.Max(math.Min(math.Min(ca[i-1][j], ca[i-1][j-1]), ca[i][j-1]), d)
			}
		}
	}
	return ca[len(p)-1][len(q)-1]
}

// directedHausdorff is the largest distance from a vertex of p to the
// nearest vertex of q (Boost's discrete Hausdorff distance).
func directedHausdorff(p, q [][2]float64, dist func(a, b [2]float64) float64) float64 {
	worst := 0.0
	for _, a := range p {
		best := math.Inf(1)
		for _, b := range q {
			best = math.Min(best, dist(a, b))
		}
		worst = math.Max(worst, best)
	}
	return worst
}

// pointDistanceFor is the point distance of g's spatial reference system:
// Andoyer's geodesic distance for a geographic one, else Cartesian.
func pointDistanceFor(g *geometry) func(a, b [2]float64) float64 {
	if geographicSRID(g.srid) {
		return andoyerDistance
	}
	return segmentLength
}

// geomPairUnit reads the two geometries of a distance function taking an
// optional unit (ST_FrechetDistance, ST_HausdorffDistance).
func geomPairUnit(fn string, args []interface{}) (*geometry, *geometry, error) {
	if len(args) != 2 && len(args) != 3 {
		return nil, nil, fmt.Errorf("%s requires 2 or 3 arguments", fn)
	}
	return geomPair2(fn, args[:2])
}

func geomPair2(fn string, args []interface{}) (*geometry, *geometry, error) {
	if len(args) != 2 {
		return nil, nil, fmt.Errorf("%s requires 2 arguments", fn)
	}
	a, err := geomArg(fn, args[0])
	if a == nil || err != nil {
		return nil, nil, err
	}
	b, err := geomArg(fn, args[1])
	if b == nil || err != nil {
		return nil, nil, err
	}
	return a, b, nil
}

// stFrechetDistance is ST_FrechetDistance of two LINESTRINGs (Boost's
// discrete Frechet distance over their vertices).
func stFrechetDistance(args []interface{}) (interface{}, error) {
	const fn = "ST_FRECHETDISTANCE"
	a, b, err := geomPairUnit(fn, args)
	if a == nil || b == nil || err != nil {
		return nil, err
	}
	if a.kind != geomLineString || b.kind != geomLineString {
		return nil, errNotImplementedCartesian(fn, a, b)
	}
	unit, null, err := lengthUnit(fn, a, args, 2)
	if null || err != nil {
		return nil, err
	}
	return discreteFrechet(a.pts, b.pts, pointDistanceFor(a)) * unit, nil
}

// lineParts lists a LINESTRING or the lines of a MULTILINESTRING.
func lineParts(g *geometry) [][][2]float64 {
	if g.kind == geomLineString {
		return [][][2]float64{g.pts}
	}
	out := make([][][2]float64, len(g.parts))
	for i, p := range g.parts {
		out[i] = p.pts
	}
	return out
}

// stHausdorffDistance is ST_HausdorffDistance with Boost's discrete rules:
// directed from the first argument's vertices for two lines or two
// MULTIPOINTs; a POINT and a MULTIPOINT give the point's nearest distance
// either way round; with a MULTILINESTRING it is the largest directed
// distance over the pairs of lines, a single LINESTRING always taken as
// the source.
func stHausdorffDistance(args []interface{}) (interface{}, error) {
	const fn = "ST_HAUSDORFFDISTANCE"
	a, b, err := geomPairUnit(fn, args)
	if a == nil || b == nil || err != nil {
		return nil, err
	}
	unit, null, err := lengthUnit(fn, a, args, 2)
	if null || err != nil {
		return nil, err
	}
	dist := pointDistanceFor(a)
	isLine := func(g *geometry) bool { return g.kind == geomLineString || g.kind == geomMultiLineString }
	switch {
	case a.kind == geomLineString && b.kind == geomLineString,
		a.kind == geomMultiPoint && b.kind == geomMultiPoint:
		return directedHausdorff(a.flattenPoints(), b.flattenPoints(), dist) * unit, nil
	case a.kind == geomPoint && b.kind == geomMultiPoint:
		return directedHausdorff(a.pts, b.pointsOnly(), dist) * unit, nil
	case a.kind == geomMultiPoint && b.kind == geomPoint:
		return directedHausdorff(b.pts, a.pointsOnly(), dist) * unit, nil
	case isLine(a) && isLine(b):
		src, dst := a, b
		if a.kind == geomMultiLineString && b.kind == geomLineString {
			src, dst = b, a
		}
		worst := 0.0
		for _, p := range lineParts(src) {
			for _, q := range lineParts(dst) {
				worst = math.Max(worst, directedHausdorff(p, q, dist))
			}
		}
		return worst * unit, nil
	}
	return nil, errNotImplementedCartesian(fn, a, b)
}

// flattenPoints lists a LINESTRING's vertices or a MULTIPOINT's points.
func (g *geometry) flattenPoints() [][2]float64 {
	if g.kind == geomLineString {
		return g.pts
	}
	return g.pointsOnly()
}
