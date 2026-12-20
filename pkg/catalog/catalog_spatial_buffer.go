package catalog

import (
	"encoding/binary"
	"fmt"
	"math"
)

// ST_Buffer of linestrings, polygons and collections (Cartesian).
//
// The buffer is built as Boost.Geometry builds it, piece by piece, and the
// pieces are then merged with the polygon overlay: a rectangle along each
// segment on the side being buffered, a join on the convex side of each
// vertex (round: an arc of join_round's points per circle divided evenly
// over the angle; miter: the offset lines' meeting point, pulled in to the
// miter limit), and end caps at a linestring's ends (end_round: a half
// circle from the left offset point, clockwise). A polygon with a positive
// distance is merged with its outward pieces; with a negative one the
// pieces inside its boundary are taken away from it. MySQL's results have
// the same point sets; Boost's vertex order and the last digits of the arc
// points are not always reproduced.

// bufferStrategies are ST_Buffer's strategy arguments, read.
type bufferStrategies struct {
	pointSet, joinSet, endSet bool
	pointCircle               bool
	pointCount                int
	joinRound                 bool
	joinCount                 int
	miterLimit                float64
	endRound                  bool
	endCount                  int
}

func errBufferArguments() error {
	return fmt.Errorf("Incorrect arguments to st_buffer") //nolint:staticcheck // MySQL's message (1210)
}

// readBufferStrategies reads ST_Buffer_Strategy values; two strategies of
// one kind are 1210, as in MySQL.
func readBufferStrategies(args []interface{}) (bufferStrategies, error) {
	s := bufferStrategies{pointCircle: true, pointCount: 32, joinRound: true, joinCount: 32, endRound: true, endCount: 32}
	for _, a := range args {
		b, _ := toString(a)
		if len(b) < 4 {
			return s, errBufferArguments()
		}
		v := 0.0
		if len(b) >= 12 {
			v = math.Float64frombits(binary.LittleEndian.Uint64([]byte(b[4:12])))
		}
		switch code := binary.LittleEndian.Uint32([]byte(b[:4])); code {
		case bufferPointCircle, bufferPointSquare:
			if s.pointSet {
				return s, errBufferArguments()
			}
			s.pointSet, s.pointCircle = true, code == bufferPointCircle
			s.pointCount = int(v)
		case bufferJoinRound, bufferJoinMiter:
			if s.joinSet {
				return s, errBufferArguments()
			}
			s.joinSet, s.joinRound = true, code == bufferJoinRound
			if s.joinRound {
				s.joinCount = int(v)
			} else {
				s.miterLimit = v
			}
		case bufferEndRound, bufferEndFlat:
			if s.endSet {
				return s, errBufferArguments()
			}
			s.endSet, s.endRound = true, code == bufferEndRound
			s.endCount = int(v)
		default:
			return s, errBufferArguments()
		}
	}
	// Fewer points than these give the same shapes in MySQL.
	s.pointCount = max(s.pointCount, 3)
	s.joinCount = max(s.joinCount, 4)
	s.endCount = max(s.endCount, 4)
	return s, nil
}

// checkBufferArguments refuses what MySQL refuses: point strategies for
// a linestring or polygon, join and end strategies for points, end
// strategies for a polygon, and a negative distance for anything but
// polygons. A collection takes any strategy.
func checkBufferArguments(g *geometry, s bufferStrategies, d float64) error {
	switch g.kind {
	case geomPoint, geomMultiPoint:
		if s.joinSet || s.endSet || d < 0 {
			return errBufferArguments()
		}
	case geomLineString, geomMultiLineString:
		if s.pointSet || d < 0 {
			return errBufferArguments()
		}
	case geomPolygon, geomMultiPolygon:
		if s.pointSet || s.endSet {
			return errBufferArguments()
		}
	case geomGeometryCollection:
		if d < 0 && !onlyPolygons(g) {
			return errBufferArguments()
		}
	}
	return nil
}

func onlyPolygons(g *geometry) bool {
	switch g.kind {
	case geomPolygon, geomMultiPolygon:
		return true
	case geomGeometryCollection:
		for _, p := range g.parts {
			if !p.isEmpty() && !onlyPolygons(p) {
				return false
			}
		}
		return true
	}
	return g.isEmpty()
}

// bufferBuilder collects the pieces of a buffer.
type bufferBuilder struct {
	srid   uint32
	r      float64 // the distance's magnitude
	s      bufferStrategies
	eps    float64 // points closer than this to a piece's corner are dropped
	pieces []*geometry
}

func (b *bufferBuilder) add(pts ...[2]float64) {
	var ring [][2]float64
	for _, p := range pts {
		if len(ring) > 0 && sqDist(ring[len(ring)-1], p) <= b.eps*b.eps {
			continue
		}
		ring = append(ring, p)
	}
	for len(ring) > 1 && sqDist(ring[len(ring)-1], ring[0]) <= b.eps*b.eps {
		ring = ring[:len(ring)-1]
	}
	area := signedRingArea(ring)
	if len(ring) < 3 || area == 0 {
		return
	}
	if area < 0 { // a lone piece is a result as is: counterclockwise, as MySQL writes shells
		reverseKeepFirst(ring)
	}
	ring = append(ring, ring[0])
	b.pieces = append(b.pieces, &geometry{kind: geomPolygon, srid: b.srid, rings: [][][2]float64{ring}})
}

// offsets are a segment's left and right offset points at both ends.
type segOffsets struct {
	la, lb, ra, rb [2]float64
}

// offsetSegment offsets a segment by r to both sides, as Boost's
// side_straight does (the unit normal times the distance, added).
func offsetSegment(a, c [2]float64, r float64) segOffsets {
	dx, dy := c[0]-a[0], c[1]-a[1]
	l := math.Sqrt(dx*dx + dy*dy)
	px, py := -dy/l, dx/l
	return segOffsets{
		la: [2]float64{a[0] + px*r, a[1] + py*r}, lb: [2]float64{c[0] + px*r, c[1] + py*r},
		ra: [2]float64{a[0] - px*r, a[1] - py*r}, rb: [2]float64{c[0] - px*r, c[1] - py*r},
	}
}

// join adds the join at vertex v from offset point p1 to p2, walking
// clockwise around v (Boost generates joins on the left of the direction
// it walks, from the incoming segment's offset to the outgoing one's).
// travel is the incoming direction, used when the path turns back.
func (b *bufferBuilder) join(v, p1, p2, travel [2]float64) {
	if b.s.joinRound {
		a1 := preciseAtan2(p1[1]-v[1], p1[0]-v[0])
		a2 := preciseAtan2(p2[1]-v[1], p2[0]-v[0])
		for a2 > a1 {
			a2 -= 2 * math.Pi
		}
		diff := a1 - a2
		n := max(int(math.Ceil(float64(b.s.joinCount)*diff/(2*math.Pi))), 1)
		step := diff / float64(n)
		pts := [][2]float64{v, p1}
		a := a1 - step
		for i := 0; i < n-1; i++ {
			c, s := arcCosSin(a)
			pts = append(pts, [2]float64{v[0] + b.r*c, v[1] + b.r*s})
			a -= step
		}
		b.add(append(pts, p2)...)
		return
	}
	n1 := [2]float64{(p1[0] - v[0]) / b.r, (p1[1] - v[1]) / b.r}
	n2 := [2]float64{(p2[0] - v[0]) / b.r, (p2[1] - v[1]) / b.r}
	dot := n1[0]*n2[0] + n1[1]*n2[1]
	limit := b.s.miterLimit * b.r
	var dir [2]float64
	dist := limit
	if 1+dot > 1e-12 {
		bx, by := n1[0]+n2[0], n1[1]+n2[1]
		bl := math.Sqrt(bx*bx + by*by)
		dir = [2]float64{bx / bl, by / bl}
		dist = math.Min(b.r*math.Sqrt(2/(1+dot)), limit)
	} else { // the path turns back: the miter points ahead
		tl := math.Hypot(travel[0], travel[1])
		dir = [2]float64{travel[0] / tl, travel[1] / tl}
	}
	b.add(v, p1, [2]float64{v[0] + dir[0]*dist, v[1] + dir[1]*dist}, p2)
}

// arcCosSin is the correctly rounded cosine and sine of a, as glibc
// gives them, in double-double arithmetic (the big-float preciseCosSin is
// too slow for a buffer's thousands of arc points).
func arcCosSin(a float64) (float64, float64) {
	if s, c, ok := preciseSinCos(a); ok {
		return c.float(), s.float()
	}
	return preciseCosSin(a)
}

// endCap adds end_round's half circle at end point e, clockwise from its
// left offset point pl to its right offset point pr.
func (b *bufferBuilder) endCap(e, pl, pr [2]float64) {
	if !b.s.endRound {
		return
	}
	alpha := preciseAtan2(pl[1]-e[1], pl[0]-e[0])
	diff := 2 * math.Pi / float64(b.s.endCount)
	pts := [][2]float64{pl}
	for i, cnt := 0, b.s.endCount/2+1; i < cnt; i++ {
		c, s := arcCosSin(alpha)
		pts = append(pts, [2]float64{e[0] + b.r*c, e[1] + b.r*s})
		alpha -= diff
	}
	b.add(append(pts, pr)...)
}

// line adds the pieces of a linestring's buffer.
func (b *bufferBuilder) line(in [][2]float64) {
	var pts [][2]float64
	for _, p := range in {
		if len(pts) == 0 || pts[len(pts)-1] != p {
			pts = append(pts, p)
		}
	}
	if len(pts) == 1 { // a line of one point is a circle with round ends
		if b.s.endRound {
			b.circle(pts[0], b.s.endCount)
		}
		return
	}
	offs := make([]segOffsets, len(pts)-1)
	for i := range offs {
		offs[i] = offsetSegment(pts[i], pts[i+1], b.r)
	}
	b.endCap(pts[0], offs[0].ra, offs[0].la)
	for i, o := range offs {
		b.add(o.ra, o.rb, o.lb, o.la)
		if i == 0 {
			continue
		}
		prev, v, next := pts[i-1], pts[i], pts[i+1]
		in := [2]float64{v[0] - prev[0], v[1] - prev[1]}
		cross := in[0]*(next[1]-v[1]) - in[1]*(next[0]-v[0])
		dot := in[0]*(next[0]-v[0]) + in[1]*(next[1]-v[1])
		switch {
		case cross == 0 && dot < 0: // the path turns back: Boost ends it there
			b.endCap(v, offs[i-1].lb, o.la)
		case cross < 0: // the left side is outside the turn
			b.join(v, offs[i-1].lb, o.la, in)
		case cross > 0:
			b.join(v, o.ra, offs[i-1].rb, [2]float64{-(next[0] - v[0]), -(next[1] - v[1])})
		}
	}
	last := len(pts) - 1
	b.endCap(pts[last], offs[last-1].lb, offs[last-1].rb)
}

// ring adds the pieces on one side of a closed ring oriented with the
// polygon's interior on its left: outside (the right side) to grow the
// polygon, inside to shrink it.
func (b *bufferBuilder) ring(open [][2]float64, inside bool) {
	n := len(open)
	offs := make([]segOffsets, n)
	for i := range open {
		offs[i] = offsetSegment(open[i], open[(i+1)%n], b.r)
	}
	for i, o := range offs {
		if inside {
			b.add(open[i], open[(i+1)%n], o.lb, o.la)
		} else {
			b.add(o.ra, o.rb, open[(i+1)%n], open[i])
		}
		prev, v, next := open[(i+n-1)%n], open[i], open[(i+1)%n]
		in := [2]float64{v[0] - prev[0], v[1] - prev[1]}
		cross := in[0]*(next[1]-v[1]) - in[1]*(next[0]-v[0])
		pi := offs[(i+n-1)%n]
		switch {
		case inside && cross < 0:
			b.join(v, pi.lb, o.la, in)
		case !inside && cross > 0:
			b.join(v, o.ra, pi.rb, [2]float64{-(next[0] - v[0]), -(next[1] - v[1])})
		}
	}
}

// circle adds a circle of count points around p.
func (b *bufferBuilder) circle(p [2]float64, count int) {
	var pts [][2]float64
	for _, u := range unitCircle(count) {
		pts = append(pts, [2]float64{p[0] + b.r*u[0], p[1] + b.r*u[1]})
	}
	b.add(pts...)
}

// orientedRings gives a polygon's rings open, with its interior on their
// left (shell counterclockwise, holes clockwise).
func orientedRings(p *geometry) [][][2]float64 {
	var out [][][2]float64
	for i, r := range p.rings {
		open := openRing(r)
		if len(open) < 3 {
			continue
		}
		open = append([][2]float64(nil), open...)
		if area := signedRingArea(open); area != 0 && (i == 0) != (area > 0) {
			reverseKeepFirst(open)
		}
		out = append(out, open)
	}
	return out
}

// unionPieces merges polygons that may overlap, pairwise in a balanced
// tree so that each overlay meets pieces of similar size.
func unionPieces(srid uint32, pieces []*geometry) []*geometry {
	switch len(pieces) {
	case 0:
		return nil
	case 1:
		return pieces
	}
	mid := len(pieces) / 2
	l, r := unionPieces(srid, pieces[:mid]), unionPieces(srid, pieces[mid:])
	if len(l) == 0 {
		return r
	}
	if len(r) == 0 {
		return l
	}
	return overlayPolygons(srid, l, r, overlayUnion)
}

// simplifyForBuffer is Boost's simplify_input: Douglas-Peucker over the
// points as given (a ring closed, its first point both ends) with a
// tolerance of a thousandth of the distance, so that features far smaller
// than the buffer do not make pieces of their own. Boost keeps a point
// whose distance from the segment between the kept ends is past the
// tolerance, the farthest first.
func simplifyForBuffer(pts [][2]float64, tol float64) [][2]float64 {
	if len(pts) <= 2 {
		return pts
	}
	keep := make([]bool, len(pts))
	keep[0], keep[len(pts)-1] = true, true
	var consider func(lo, hi int)
	consider = func(lo, hi int) {
		if hi-lo < 2 {
			return
		}
		md, cand := -1.0, -1
		for i := lo + 1; i < hi; i++ {
			if d := pointSegmentSqDist(pts[i], pts[lo], pts[hi]); md < d {
				md, cand = d, i
			}
		}
		if cand >= 0 && tol*tol < md {
			keep[cand] = true
			consider(lo, cand)
			consider(cand, hi)
		}
	}
	consider(0, len(pts)-1)
	out := make([][2]float64, 0, len(pts))
	for i, p := range pts {
		if keep[i] {
			out = append(out, p)
		}
	}
	return out
}

// pointSegmentSqDist is the squared distance from p to segment a-b, as
// Boost's projected_point computes it.
func pointSegmentSqDist(p, a, b [2]float64) float64 {
	vx, vy := b[0]-a[0], b[1]-a[1]
	wx, wy := p[0]-a[0], p[1]-a[1]
	c1 := wx*vx + wy*vy
	if c1 <= 0 {
		return wx*wx + wy*wy
	}
	c2 := vx*vx + vy*vy
	if c2 <= c1 {
		return sqDist(p, b)
	}
	t := c1 / c2
	return sqDist(p, [2]float64{a[0] + t*vx, a[1] + t*vy})
}

// simplifiedPolygon is p with every ring simplified for a buffer; rings
// left with fewer than three distinct points are dropped (a dropped shell
// drops the polygon).
func simplifiedPolygon(p *geometry, tol float64) *geometry {
	out := &geometry{kind: geomPolygon, srid: p.srid}
	for i, r := range p.rings {
		sr := simplifyForBuffer(r, tol)
		if len(sr) < 4 {
			if i == 0 {
				return nil
			}
			continue
		}
		out.rings = append(out.rings, sr)
	}
	return out
}

// bufferGeometry is the buffer of g at distance d (not 0) under s.
func bufferGeometry(g *geometry, d float64, s bufferStrategies) *geometry {
	var pts [][2]float64
	var lines [][][2]float64
	var polys []*geometry
	collectUnionParts(g, &pts, &lines, &polys)
	scale := 1.0
	for _, p := range pts {
		scale = math.Max(scale, math.Max(math.Abs(p[0]), math.Abs(p[1])))
	}
	for _, ln := range lines {
		for _, p := range ln {
			scale = math.Max(scale, math.Max(math.Abs(p[0]), math.Abs(p[1])))
		}
	}
	for _, p := range polys {
		for _, r := range p.rings {
			for _, v := range r {
				scale = math.Max(scale, math.Max(math.Abs(v[0]), math.Abs(v[1])))
			}
		}
	}
	b := &bufferBuilder{srid: g.srid, r: math.Abs(d), s: s, eps: (scale + math.Abs(d)) * 1e-13}
	tol := math.Abs(d) / 1000
	for i, ln := range lines {
		lines[i] = simplifyForBuffer(ln, tol)
	}
	kept := polys[:0:0]
	for _, p := range polys {
		if sp := simplifiedPolygon(p, tol); sp != nil {
			kept = append(kept, sp)
		}
	}
	polys = kept

	if d < 0 {
		var out []*geometry
		for _, p := range unionPolygonSet(g.srid, polys) {
			b.pieces = nil
			for _, r := range orientedRings(p) {
				b.ring(r, true)
			}
			out = append(out, overlayPolygons(g.srid, []*geometry{p}, unionPieces(g.srid, b.pieces), overlayDifference)...)
		}
		return buildUnionGeometry(g.srid, nil, nil, out)
	}

	for _, p := range pts {
		if s.pointCircle {
			b.circle(p, s.pointCount)
		} else {
			b.add([2]float64{p[0] - b.r, p[1] - b.r}, [2]float64{p[0] + b.r, p[1] - b.r},
				[2]float64{p[0] + b.r, p[1] + b.r}, [2]float64{p[0] - b.r, p[1] + b.r})
		}
	}
	for _, ln := range lines {
		b.line(ln)
	}
	for _, p := range polys {
		for _, r := range orientedRings(p) {
			b.ring(r, false)
		}
	}
	merged := unionPieces(g.srid, b.pieces)
	if len(polys) > 0 {
		whole := unionPolygonSet(g.srid, polys)
		if len(merged) == 0 {
			merged = whole
		} else {
			merged = overlayPolygons(g.srid, whole, merged, overlayUnion)
		}
	}
	return buildUnionGeometry(g.srid, nil, nil, merged)
}
