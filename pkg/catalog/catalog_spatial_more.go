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
	}
	buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(v))
	return string(buf), nil
}

// stBuffer is ST_Buffer of a point: a circle of 32 points (point_circle's
// count) or a square, counter-clockwise from the point at angle 0, as
// MySQL reverses Boost's clockwise ring. A distance of 0 is the point.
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
	circle, count := true, 32.0
	for _, s := range args[2:] {
		b, _ := toString(s)
		if len(b) < 4 {
			return nil, fmt.Errorf("Incorrect arguments to st_buffer") //nolint:staticcheck // MySQL's message (1210)
		}
		switch binary.LittleEndian.Uint32([]byte(b[:4])) {
		case bufferPointCircle:
			if len(b) >= 12 {
				count = math.Float64frombits(binary.LittleEndian.Uint64([]byte(b[4:12])))
			}
		case bufferPointSquare:
			circle = false
		}
	}
	if g.kind != geomPoint || geographicSRID(g.srid) {
		return nil, errSpatialNotSupported
	}
	if d == 0 {
		return g.encode(), nil
	}
	if d < 0 {
		return nil, fmt.Errorf("Incorrect arguments to st_buffer") //nolint:staticcheck // MySQL's message (1210): a point has no negative buffer
	}
	x, y := g.pts[0][0], g.pts[0][1]
	var cw [][2]float64 // Boost's clockwise ring
	if circle {
		n := int(count)
		if n < 3 {
			n = 3
		}
		for _, u := range unitCircle(n) {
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
