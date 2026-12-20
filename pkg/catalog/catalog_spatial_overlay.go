package catalog

import (
	"math"
	"sort"
)

// Boolean overlay of polygonal regions (ST_Union, ST_Intersection,
// ST_Difference and ST_SymDifference of Cartesian polygons).
//
// Every ring is oriented with the region's interior on its left (shells
// counterclockwise, holes clockwise). Each edge is split where it meets the
// other operand's boundary, and every piece is classified against the other
// region: inside, outside, or shared with one of its edges (same or opposite
// direction). The operation keeps a subset of the pieces, and the result's
// rings are traced from them, always taking the sharpest left turn so that
// rings touching at a point stay separate rings. Rings are then sorted into
// shells and holes by orientation.
//
// The results are the same point sets as MySQL's (Boost.Geometry's), in the
// same orientation. Boost's vertex order is not reproduced in general: a
// traced ring starts at its first vertex shared with the other operand,
// counted along the first operand's rings as MySQL hands them to Boost
// (shells clockwise), which agrees with MySQL in the common cases, and
// collinear vertices are dropped from traced rings, where Boost keeps some.
// A ring no piece of the other operand touches is returned as written.

type overlayOp int

const (
	overlayIntersection overlayOp = iota
	overlayUnion
	overlayDifference
)

// ovRing is one ring of an operand, oriented with the interior on its left.
type ovRing struct {
	pts   [][2]float64 // open ring (last vertex != first), interior on the left
	orig  [][2]float64 // the ring as written (closed)
	src   int          // 0: first operand, 1: second operand
	split bool         // some edge was split, or a vertex touches the other operand
}

// ovPiece is a piece of a ring edge after splitting, from a to b.
type ovPiece struct {
	a, b [2]float64
	ring int // index into the overlay's rings
	seq  int // position of the piece along its ring
}

type ovSnap struct {
	q     float64
	cells map[[2]int64][][2]float64
}

func (s *ovSnap) key(p [2]float64) [2]int64 {
	return [2]int64{int64(math.Floor(p[0] / s.q)), int64(math.Floor(p[1] / s.q))}
}

// at returns the vertex within q of p already seen, or records p.
func (s *ovSnap) at(p [2]float64) [2]float64 {
	k := s.key(p)
	for dx := int64(-1); dx <= 1; dx++ {
		for dy := int64(-1); dy <= 1; dy++ {
			for _, v := range s.cells[[2]int64{k[0] + dx, k[1] + dy}] {
				if math.Abs(v[0]-p[0]) <= s.q && math.Abs(v[1]-p[1]) <= s.q {
					return v
				}
			}
		}
	}
	s.cells[k] = append(s.cells[k], p)
	return p
}

// overlayPolygons computes op over the regions of polygons a and b. Each
// operand's polygons must not overlap each other (a valid MULTIPOLYGON);
// unionPolygonSet merges overlapping ones first.
func overlayPolygons(srid uint32, a, b []*geometry, op overlayOp) []*geometry {
	scale := 1.0
	for _, set := range [][]*geometry{a, b} {
		for _, p := range set {
			for _, r := range p.rings {
				for _, v := range r {
					scale = math.Max(scale, math.Max(math.Abs(v[0]), math.Abs(v[1])))
				}
			}
		}
	}
	snap := &ovSnap{q: scale * 1e-12, cells: map[[2]int64][][2]float64{}}

	var rings []ovRing
	addRings := func(set []*geometry, src int) {
		for _, p := range set {
			for i, r := range p.rings {
				open := openRing(r)
				if len(open) < 3 {
					continue
				}
				for k := range open {
					open[k] = snap.at(open[k])
				}
				area := signedRingArea(open)
				if area == 0 {
					continue
				}
				if (i == 0) != (area > 0) {
					reverseKeepFirst(open)
				}
				rings = append(rings, ovRing{pts: open, orig: r, src: src})
			}
		}
	}
	addRings(a, 0)
	addRings(b, 1)
	original := map[[2]float64]bool{}
	for _, r := range rings {
		for _, v := range r.pts {
			original[v] = true
		}
	}

	// Split points per edge: edge (ring, k) runs from pts[k] to pts[k+1].
	type edgeRef struct{ ring, k int }
	splits := map[edgeRef][][2]float64{}
	edgeEnds := func(e edgeRef) ([2]float64, [2]float64) {
		pts := rings[e.ring].pts
		return pts[e.k], pts[(e.k+1)%len(pts)]
	}
	var aEdges, bEdges []edgeRef
	for ri, r := range rings {
		for k := range r.pts {
			if r.src == 0 {
				aEdges = append(aEdges, edgeRef{ri, k})
			} else {
				bEdges = append(bEdges, edgeRef{ri, k})
			}
		}
	}
	touched := map[[2]float64]bool{} // vertices on both boundaries
	addSplit := func(e edgeRef, p [2]float64) {
		splits[e] = append(splits[e], p)
		touched[p] = true
		rings[e.ring].split = true
	}
	// The second operand's edges by their smallest x, so each edge of the
	// first is compared only with edges whose x ranges can overlap its own.
	bMinX := make([]float64, len(bEdges))
	sort.Slice(bEdges, func(i, j int) bool {
		bi1, bi2 := edgeEnds(bEdges[i])
		bj1, bj2 := edgeEnds(bEdges[j])
		return math.Min(bi1[0], bi2[0]) < math.Min(bj1[0], bj2[0])
	})
	for i, e := range bEdges {
		b1, b2 := edgeEnds(e)
		bMinX[i] = math.Min(b1[0], b2[0])
	}
	for _, ea := range aEdges {
		a1, a2 := edgeEnds(ea)
		aMaxX := math.Max(a1[0], a2[0]) + snap.q
		for i := 0; i < len(bEdges) && bMinX[i] <= aMaxX; i++ {
			eb := bEdges[i]
			b1, b2 := edgeEnds(eb)
			if math.Max(b1[0], b2[0]) < math.Min(a1[0], a2[0])-snap.q ||
				math.Max(a1[1], a2[1]) < math.Min(b1[1], b2[1])-snap.q ||
				math.Max(b1[1], b2[1]) < math.Min(a1[1], a2[1])-snap.q {
				continue
			}
			for _, p := range ovEdgeMeets(a1, a2, b1, b2, snap) {
				addSplit(ea, p)
				addSplit(eb, p)
			}
		}
	}

	// Cut every edge into pieces.
	var pieces []ovPiece
	for ri, r := range rings {
		n := len(r.pts)
		seq := 0
		for k := 0; k < n; k++ {
			p, q := r.pts[k], r.pts[(k+1)%n]
			cuts := splits[edgeRef{ri, k}]
			dx, dy := q[0]-p[0], q[1]-p[1]
			ll := dx*dx + dy*dy
			sort.Slice(cuts, func(i, j int) bool {
				ti := (cuts[i][0]-p[0])*dx + (cuts[i][1]-p[1])*dy
				tj := (cuts[j][0]-p[0])*dx + (cuts[j][1]-p[1])*dy
				return ti < tj
			})
			prev := p
			for _, c := range cuts {
				t := ((c[0]-p[0])*dx + (c[1]-p[1])*dy) / ll
				if c == prev || c == q || t <= 0 || t >= 1 {
					continue
				}
				pieces = append(pieces, ovPiece{a: prev, b: c, ring: ri, seq: seq})
				seq++
				prev = c
			}
			if prev != q {
				pieces = append(pieces, ovPiece{a: prev, b: q, ring: ri, seq: seq})
				seq++
			}
		}
	}

	// Classify the pieces against the other operand.
	const (
		clsOutside = iota
		clsInside
		clsSame
		clsOpposite
	)
	type pieceKey struct{ a, b [2]float64 }
	bPieces := map[pieceKey]bool{}
	aPieces := map[pieceKey]bool{}
	for _, pc := range pieces {
		if rings[pc.ring].src == 1 {
			bPieces[pieceKey{pc.a, pc.b}] = true
		} else {
			aPieces[pieceKey{pc.a, pc.b}] = true
		}
	}
	other := [2]*regionIndex{newRegionIndex(b), newRegionIndex(a)}
	shared := map[pieceKey]bool{} // pieces on both boundaries, either direction
	classify := func(pc ovPiece) int {
		src := rings[pc.ring].src
		theirs := bPieces
		if src == 1 {
			theirs = aPieces
		}
		if theirs[pieceKey{pc.a, pc.b}] {
			return clsSame
		}
		if theirs[pieceKey{pc.b, pc.a}] {
			return clsOpposite
		}
		mid := [2]float64{(pc.a[0] + pc.b[0]) / 2, (pc.a[1] + pc.b[1]) / 2}
		switch other[src].locate(mid) {
		case locInside:
			return clsInside
		case locOutside:
			return clsOutside
		}
		// On the other boundary without matching a piece of it (a split
		// lost to rounding): decide by the side the interiors lie on.
		dx, dy := pc.b[0]-pc.a[0], pc.b[1]-pc.a[1]
		l := math.Hypot(dx, dy)
		off := math.Max(l*1e-6, snap.q*1e3)
		left := [2]float64{mid[0] - dy/l*off, mid[1] + dx/l*off}
		if other[src].locate(left) == locInside {
			return clsSame
		}
		return clsOpposite
	}

	var keep []ovPiece
	for _, pc := range pieces {
		src := rings[pc.ring].src
		cls := classify(pc)
		if cls == clsSame || cls == clsOpposite {
			shared[pieceKey{pc.a, pc.b}] = true
			shared[pieceKey{pc.b, pc.a}] = true
		}
		switch op {
		case overlayIntersection:
			if cls == clsInside || (cls == clsSame && src == 0) {
				keep = append(keep, pc)
			}
		case overlayUnion:
			if cls == clsOutside || (cls == clsSame && src == 0) {
				keep = append(keep, pc)
			}
		case overlayDifference:
			switch {
			case src == 0 && (cls == clsOutside || cls == clsOpposite):
				keep = append(keep, pc)
			case src == 1 && cls == clsInside:
				keep = append(keep, ovPiece{a: pc.b, b: pc.a, ring: pc.ring, seq: pc.seq})
			}
		}
	}

	traced := traceOverlayRings(keep)

	// Rank of the vertices both boundaries share, in the order MySQL's Boost
	// call meets them: the first operand's rings with shells clockwise.
	rank := map[[2]float64]int{}
	next := 0
	for _, src := range []int{0, 1} {
		for ri, r := range rings {
			if r.src != src {
				continue
			}
			// r.pts has the interior on the left and starts at the ring's
			// first written vertex; Boost's order is the reverse direction.
			n := len(r.pts)
			for i := 0; i < n; i++ {
				k := (n - i) % n
				v := r.pts[k]
				if _, ok := rank[v]; !ok && touched[v] {
					rank[v] = next
					next++
				}
				// The edge from v to the next vertex in this order is
				// edge k-1 walked backwards.
				cuts := append([][2]float64(nil), splits[edgeRef{ri, (k - 1 + n) % n}]...)
				sort.Slice(cuts, func(x, y int) bool {
					return sqDist(cuts[x], v) < sqDist(cuts[y], v)
				})
				for _, c := range cuts {
					if _, ok := rank[c]; !ok {
						rank[c] = next
						next++
					}
				}
			}
		}
	}

	type outRing struct {
		pts   [][2]float64 // closed
		area  float64
		first int // rank of its first vertex, for ordering
	}
	var shells, holes []outRing
	for _, tr := range traced {
		for _, loop := range splitRepeatedVertices(tr) {
			ring := loop.pts
			if loop.whole >= 0 && !rings[loop.whole].split {
				ring = orientedOriginal(rings[loop.whole], signedRingArea(ring) > 0)
			} else {
				// Collinear vertices go where both boundaries run together
				// or where a split made them; the operands' own stay, as
				// Boost keeps them.
				ring = dropCollinear(ring, func(prev, v, next [2]float64) bool {
					return original[v] && !shared[pieceKey{prev, v}] && !shared[pieceKey{v, next}]
				})
				if len(ring) < 3 {
					continue
				}
				// Boost starts at a shared vertex its walk (the reverse of
				// ours) leaves along an edge of one operand only.
				best, bestRank := -1, math.MaxInt
				for i, v := range ring {
					prev := ring[(i-1+len(ring))%len(ring)]
					if r, ok := rank[v]; ok && r < bestRank && !shared[pieceKey{prev, v}] {
						best, bestRank = i, r
					}
				}
				if best > 0 {
					ring = append(append([][2]float64(nil), ring[best:]...), ring[:best]...)
				}
				ring = append(ring, ring[0])
			}
			area := signedRingArea(openRing(ring))
			if math.Abs(area) <= snap.q*scale {
				continue
			}
			first := math.MaxInt
			if r, ok := rank[ring[0]]; ok {
				first = r
			}
			o := outRing{pts: ring, area: area, first: first}
			if area > 0 {
				shells = append(shells, o)
			} else {
				holes = append(holes, o)
			}
		}
	}

	sort.SliceStable(shells, func(i, j int) bool { return shells[i].first < shells[j].first })
	sort.SliceStable(holes, func(i, j int) bool { return holes[i].first < holes[j].first })
	out := make([]*geometry, len(shells))
	for i, s := range shells {
		out[i] = &geometry{kind: geomPolygon, srid: srid, rings: [][][2]float64{s.pts}}
	}
	for _, h := range holes {
		best := -1
		for i, s := range shells {
			if !ringHoldsRing(s.pts, h.pts) {
				continue
			}
			if best < 0 || s.area < shells[best].area {
				best = i
			}
		}
		if best >= 0 {
			out[best].rings = append(out[best].rings, h.pts)
		}
	}
	return out
}

// tracedRing is a ring traced from kept pieces; whole is the source ring when
// the ring is exactly one source ring's unsplit pieces, else -1.
type tracedRing struct {
	pts   [][2]float64 // open
	whole int
}

func traceOverlayRings(keep []ovPiece) []tracedRing {
	out := map[[2]float64][]int{}
	for i, pc := range keep {
		out[pc.a] = append(out[pc.a], i)
	}
	used := make([]bool, len(keep))
	var rings []tracedRing
	for start := range keep {
		if used[start] {
			continue
		}
		used[start] = true
		pts := [][2]float64{keep[start].a}
		whole := keep[start].ring
		cur := start
		closed := false
		for steps := 0; steps <= len(keep); steps++ {
			pc := keep[cur]
			if pc.b == keep[start].a {
				closed = true
				break
			}
			pts = append(pts, pc.b)
			din := [2]float64{pc.b[0] - pc.a[0], pc.b[1] - pc.a[1]}
			nxt, bestAng := -1, math.Inf(-1)
			for _, j := range out[pc.b] {
				if used[j] {
					continue
				}
				d := [2]float64{keep[j].b[0] - keep[j].a[0], keep[j].b[1] - keep[j].a[1]}
				ang := math.Atan2(din[0]*d[1]-din[1]*d[0], din[0]*d[0]+din[1]*d[1])
				if ang > bestAng {
					nxt, bestAng = j, ang
				}
			}
			if nxt < 0 {
				break
			}
			used[nxt] = true
			if keep[nxt].ring != whole {
				whole = -1
			}
			cur = nxt
		}
		if closed && len(pts) >= 3 {
			rings = append(rings, tracedRing{pts: pts, whole: whole})
		}
	}
	return rings
}

// ovEdgeMeets returns the points where segments a1a2 and b1b2 meet: shared
// endpoints, endpoints lying on the other segment, and proper crossings.
// Points are snapped, so both edges get the same coordinates.
func ovEdgeMeets(a1, a2, b1, b2 [2]float64, snap *ovSnap) [][2]float64 {
	var pts [][2]float64
	onSeg := func(p, s1, s2 [2]float64) bool {
		if p == s1 || p == s2 {
			return true
		}
		dx, dy := s2[0]-s1[0], s2[1]-s1[1]
		l := math.Hypot(dx, dy)
		if l == 0 {
			return false
		}
		// Distance from p to the line, and position along the segment.
		if math.Abs((p[0]-s1[0])*dy-(p[1]-s1[1])*dx)/l > snap.q {
			return false
		}
		t := ((p[0]-s1[0])*dx + (p[1]-s1[1])*dy) / (l * l)
		return t > 0 && t < 1
	}
	for _, c := range [][3][2]float64{{a1, b1, b2}, {a2, b1, b2}, {b1, a1, a2}, {b2, a1, a2}} {
		if onSeg(c[0], c[1], c[2]) {
			pts = append(pts, c[0])
		}
	}
	if len(pts) > 0 {
		return pts
	}
	d1 := cross2D(b1, b2, a1)
	d2 := cross2D(b1, b2, a2)
	d3 := cross2D(a1, a2, b1)
	d4 := cross2D(a1, a2, b2)
	if ((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0)) {
		t := d1 / (d1 - d2)
		p := [2]float64{a1[0] + t*(a2[0]-a1[0]), a1[1] + t*(a2[1]-a1[1])}
		pts = append(pts, snap.at(p))
	}
	return pts
}

// regionIndex locates points against a set of non-overlapping polygons
// (inside, on the boundary or outside), with the rings' edges filed in bands so
// that a point meets only the edges its band crosses: classifying every
// piece by scanning every edge made large overlays (a buffer's merges)
// quadratic. Inside the region is an odd count of ring crossings to the
// right of the point, holes included, since the polygons do not overlap.
type regionIndex struct {
	minY, h float64
	swap    bool           // bands run along x (x and y swapped): the region is wider than tall
	bands   [][][4]float64 // edges a.x, a.y, b.x, b.y
}

func newRegionIndex(polys []*geometry) *regionIndex {
	var edges [][4]float64
	minX, maxX := math.Inf(1), math.Inf(-1)
	minY, maxY := math.Inf(1), math.Inf(-1)
	for _, p := range polys {
		for _, r := range p.rings {
			for i := 1; i < len(r); i++ {
				edges = append(edges, [4]float64{r[i-1][0], r[i-1][1], r[i][0], r[i][1]})
				minX = math.Min(minX, math.Min(r[i-1][0], r[i][0]))
				maxX = math.Max(maxX, math.Max(r[i-1][0], r[i][0]))
				minY = math.Min(minY, math.Min(r[i-1][1], r[i][1]))
				maxY = math.Max(maxY, math.Max(r[i-1][1], r[i][1]))
			}
		}
	}
	ix := &regionIndex{}
	if len(edges) == 0 {
		return ix
	}
	if maxX-minX > maxY-minY {
		ix.swap = true
		minY, maxY = minX, maxX
		for i, e := range edges {
			edges[i] = [4]float64{e[1], e[0], e[3], e[2]}
		}
	}
	n := min(max(int(math.Sqrt(float64(len(edges)))), 1), 4096)
	ix.minY = minY - geomEpsilon
	ix.h = (maxY + geomEpsilon - ix.minY) / float64(n)
	if !(ix.h > 0) {
		n, ix.h = 1, 1
	}
	ix.bands = make([][][4]float64, n)
	for _, e := range edges {
		lo := ix.band(math.Min(e[1], e[3]) - geomEpsilon)
		hi := ix.band(math.Max(e[1], e[3]) + geomEpsilon)
		for k := lo; k <= hi; k++ {
			ix.bands[k] = append(ix.bands[k], e)
		}
	}
	return ix
}

func (ix *regionIndex) band(y float64) int {
	k := int(math.Floor((y - ix.minY) / ix.h))
	return min(max(k, 0), len(ix.bands)-1)
}

func (ix *regionIndex) locate(p [2]float64) int {
	if len(ix.bands) == 0 {
		return locOutside
	}
	if ix.swap {
		p = [2]float64{p[1], p[0]}
	}
	inside := false
	for _, e := range ix.bands[ix.band(p[1])] {
		a, b := [2]float64{e[0], e[1]}, [2]float64{e[2], e[3]}
		if onSegment(p, a, b) {
			return locBoundary
		}
		if (a[1] > p[1]) != (b[1] > p[1]) {
			if x := a[0] + (p[1]-a[1])*(b[0]-a[0])/(b[1]-a[1]); p[0] < x {
				inside = !inside
			}
		}
	}
	if inside {
		return locInside
	}
	return locOutside
}

func ringHoldsRing(shell, hole [][2]float64) bool {
	poly := &geometry{kind: geomPolygon, rings: [][][2]float64{shell}}
	for _, v := range hole {
		switch polygonLocation(v, poly) {
		case locInside:
			return true
		case locOutside:
			return false
		}
	}
	// Every vertex on the shell's boundary: test an edge midpoint.
	for i := 0; i+1 < len(hole); i++ {
		m := [2]float64{(hole[i][0] + hole[i+1][0]) / 2, (hole[i][1] + hole[i+1][1]) / 2}
		switch polygonLocation(m, poly) {
		case locInside:
			return true
		case locOutside:
			return false
		}
	}
	return false
}

// orientedOriginal returns a source ring as written, reversed if needed to be
// counterclockwise (wantPositive) or clockwise, keeping its first vertex.
func orientedOriginal(r ovRing, wantPositive bool) [][2]float64 {
	ring := append([][2]float64(nil), r.orig...)
	if len(ring) == 0 || ring[0] != ring[len(ring)-1] {
		ring = append(ring, ring[0])
	}
	if (signedRingArea(openRing(ring)) > 0) != wantPositive {
		for i, j := 0, len(ring)-1; i < j; i, j = i+1, j-1 {
			ring[i], ring[j] = ring[j], ring[i]
		}
	}
	return ring
}

// dropCollinear removes vertices lying on the segment between their
// neighbours, except those keep says to keep (asked with the ring's own
// neighbours, before any removal).
func dropCollinear(pts [][2]float64, keep func(prev, v, next [2]float64) bool) [][2]float64 {
	n := len(pts)
	out := make([][2]float64, 0, n)
	for i, v := range pts {
		p := pts[(i-1+n)%n]
		q := pts[(i+1)%n]
		c := cross2D(p, v, q)
		scale := math.Max(sqDist(p, v), sqDist(v, q))
		if math.Abs(c) <= 1e-12*scale && (v[0]-p[0])*(q[0]-v[0])+(v[1]-p[1])*(q[1]-v[1]) > 0 && !keep(p, v, q) {
			continue
		}
		out = append(out, v)
	}
	return out
}

// splitRepeatedVertices cuts a traced ring that passes a vertex twice (a hole
// touching its shell at a point) into simple rings.
func splitRepeatedVertices(tr tracedRing) []tracedRing {
	var out []tracedRing
	var cur [][2]float64
	at := map[[2]float64]int{}
	for _, v := range tr.pts {
		if j, ok := at[v]; ok {
			loop := append([][2]float64(nil), cur[j:]...)
			if len(loop) >= 3 {
				out = append(out, tracedRing{pts: loop, whole: -1})
			}
			for _, w := range cur[j+1:] {
				delete(at, w)
			}
			cur = cur[:j+1]
			continue
		}
		at[v] = len(cur)
		cur = append(cur, v)
	}
	if len(out) == 0 {
		return []tracedRing{tr}
	}
	if len(cur) >= 3 {
		out = append([]tracedRing{{pts: cur, whole: -1}}, out...)
	}
	return out
}

// reverseKeepFirst reverses an open ring in place, keeping its first vertex.
func reverseKeepFirst(r [][2]float64) {
	for i, j := 1, len(r)-1; i < j; i, j = i+1, j-1 {
		r[i], r[j] = r[j], r[i]
	}
}

func sqDist(a, b [2]float64) float64 {
	dx, dy := a[0]-b[0], a[1]-b[1]
	return dx*dx + dy*dy
}

// unionPolygonSet merges possibly overlapping polygons into non-overlapping
// ones.
func unionPolygonSet(srid uint32, polys []*geometry) []*geometry {
	disjoint := true
	for i := 0; i < len(polys) && disjoint; i++ {
		for j := i + 1; j < len(polys); j++ {
			if intersectsGeometry(polys[i], polys[j]) {
				disjoint = false
				break
			}
		}
	}
	if disjoint {
		return polys
	}
	var acc []*geometry
	for _, p := range polys {
		if p == nil || p.isEmpty() {
			continue
		}
		if len(acc) == 0 {
			acc = []*geometry{p}
			continue
		}
		acc = overlayPolygons(srid, acc, []*geometry{p}, overlayUnion)
	}
	return acc
}
