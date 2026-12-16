package catalog

import (
	"fmt"
	"math"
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
