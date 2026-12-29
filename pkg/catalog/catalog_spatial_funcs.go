package catalog

import (
	"fmt"
	"math"
	"strings"
)

// The ST_ spatial functions (MySQL 8.4's commonly used subset); see
// catalog_spatial.go for the value format and axis rules.

func init() {
	h := scalarFunctionHandlers
	for name, kind := range map[string]uint32{
		"ST_GEOMFROMTEXT": 0, "ST_GEOMETRYFROMTEXT": 0, "ST_POINTFROMTEXT": geomPoint,
		"ST_LINEFROMTEXT": geomLineString, "ST_LINESTRINGFROMTEXT": geomLineString,
		"ST_POLYFROMTEXT": geomPolygon, "ST_POLYGONFROMTEXT": geomPolygon,
		"ST_MPOINTFROMTEXT": geomMultiPoint, "ST_MULTIPOINTFROMTEXT": geomMultiPoint,
		"ST_MLINEFROMTEXT": geomMultiLineString, "ST_MULTILINESTRINGFROMTEXT": geomMultiLineString,
		"ST_MPOLYFROMTEXT": geomMultiPolygon, "ST_MULTIPOLYGONFROMTEXT": geomMultiPolygon,
		"ST_GEOMCOLLFROMTEXT": geomGeometryCollection, "ST_GEOMETRYCOLLECTIONFROMTEXT": geomGeometryCollection,
		"ST_GEOMCOLLFROMTXT": geomGeometryCollection,
	} {
		h[name] = geomFromTextHandler(name, kind)
		if wkb := strings.Replace(name, "TEXT", "WKB", 1); wkb != name {
			h[wkb] = geomFromWKBHandler(wkb, kind)
		}
	}
	h["ST_GEOMFROMGEOJSON"] = geomFromGeoJSONHandler
	h["POINT"] = pointConstructor
	h["LINESTRING"] = collectionConstructor("linestring", geomLineString)
	h["POLYGON"] = collectionConstructor("polygon", geomPolygon)
	h["MULTIPOINT"] = collectionConstructor("multipoint", geomMultiPoint)
	h["MULTILINESTRING"] = collectionConstructor("multilinestring", geomMultiLineString)
	h["MULTIPOLYGON"] = collectionConstructor("multipolygon", geomMultiPolygon)
	h["GEOMETRYCOLLECTION"] = collectionConstructor("geometrycollection", geomGeometryCollection)
	h["GEOMCOLLECTION"] = collectionConstructor("geomcollection", geomGeometryCollection)
	h["ST_SRID"] = stSRID
	h["ST_ASTEXT"] = stAsText("ST_ASTEXT")
	h["ST_ASWKT"] = stAsText("ST_ASWKT")
	h["ST_ASBINARY"] = stAsBinary("ST_ASBINARY")
	h["ST_ASWKB"] = stAsBinary("ST_ASWKB")
	h["ST_ASGEOJSON"] = stAsGeoJSON
	h["ST_X"] = stCoordinate("ST_X", 0, false)
	h["ST_Y"] = stCoordinate("ST_Y", 1, false)
	h["ST_LATITUDE"] = stCoordinate("ST_LATITUDE", 1, true)
	h["ST_LONGITUDE"] = stCoordinate("ST_LONGITUDE", 0, true)
	h["ST_GEOMETRYTYPE"] = geomUnary("ST_GEOMETRYTYPE", func(g *geometry) (interface{}, error) { return geometryTypeName(g.kind), nil })
	h["ST_ISEMPTY"] = geomUnary("ST_ISEMPTY", func(g *geometry) (interface{}, error) { return boolInt(g.isEmpty()), nil })
	h["ST_ISVALID"] = geomUnary("ST_ISVALID", func(g *geometry) (interface{}, error) { return boolInt(g.simpleRings()), nil })
	h["ST_DIMENSION"] = geomUnary("ST_DIMENSION", func(g *geometry) (interface{}, error) { return int64(g.dimension()), nil })
	h["ST_ISCLOSED"] = geomUnary("ST_ISCLOSED", stIsClosed)
	h["ST_NUMPOINTS"] = geomUnary("ST_NUMPOINTS", func(g *geometry) (interface{}, error) {
		if g.kind != geomLineString {
			return nil, nil
		}
		return int64(len(g.pts)), nil
	})
	h["ST_NUMGEOMETRIES"] = geomUnary("ST_NUMGEOMETRIES", func(g *geometry) (interface{}, error) {
		if g.kind < geomMultiPoint {
			return int64(1), nil
		}
		return int64(len(g.parts)), nil
	})
	h["ST_NUMINTERIORRINGS"] = geomUnary("ST_NUMINTERIORRINGS", stNumInteriorRings)
	h["ST_NUMINTERIORRING"] = geomUnary("ST_NUMINTERIORRING", stNumInteriorRings)
	h["ST_EXTERIORRING"] = geomUnary("ST_EXTERIORRING", func(g *geometry) (interface{}, error) {
		if g.kind != geomPolygon {
			return nil, nil
		}
		return (&geometry{kind: geomLineString, srid: g.srid, pts: g.rings[0]}).encode(), nil
	})
	h["ST_STARTPOINT"] = geomUnary("ST_STARTPOINT", func(g *geometry) (interface{}, error) { return linePoint(g, 1, false), nil })
	h["ST_ENDPOINT"] = geomUnary("ST_ENDPOINT", func(g *geometry) (interface{}, error) { return linePoint(g, 1, true), nil })
	h["ST_POINTN"] = geomIndexed("ST_POINTN", func(g *geometry, n int) interface{} { return linePoint(g, n, false) })
	h["ST_GEOMETRYN"] = geomIndexed("ST_GEOMETRYN", func(g *geometry, n int) interface{} {
		if g.kind < geomMultiPoint || n < 1 || n > len(g.parts) {
			return nil
		}
		return g.parts[n-1].encode()
	})
	h["ST_INTERIORRINGN"] = geomIndexed("ST_INTERIORRINGN", func(g *geometry, n int) interface{} {
		if g.kind != geomPolygon || n < 1 || n >= len(g.rings) {
			return nil
		}
		return (&geometry{kind: geomLineString, srid: g.srid, pts: g.rings[n]}).encode()
	})
	h["ST_ENVELOPE"] = geomUnary("ST_ENVELOPE", func(g *geometry) (interface{}, error) {
		if g.isEmpty() {
			return g.encode(), nil
		}
		return envelopeGeometry(g.bounds(), g.srid).encode(), nil
	})
	h["ST_CENTROID"] = geomUnary("ST_CENTROID", func(g *geometry) (interface{}, error) {
		c, ok := g.centroid()
		if !ok {
			return nil, nil
		}
		return (&geometry{kind: geomPoint, srid: g.srid, pts: [][2]float64{c}}).encode(), nil
	})
	h["ST_MAKEENVELOPE"] = stMakeEnvelope
	h["ST_AREA"] = geomUnary("ST_AREA", func(g *geometry) (interface{}, error) {
		if g.kind != geomPolygon && g.kind != geomMultiPolygon {
			// MySQL's 3516: the area of a point or a line is no 0.
			return nil, fmt.Errorf("POLYGON/MULTIPOLYGON value is a geometry of unexpected type %s in st_area.", geometryTypeName(g.kind)) //nolint:staticcheck // MySQL's message (3516)
		}
		if geographicSRID(g.srid) {
			return nil, errSpatialNotSupported
		}
		return g.area(), nil
	})
	h["ST_LENGTH"] = stLength
	h["ST_DISTANCE"] = stDistance
	h["ST_DISTANCE_SPHERE"] = stDistanceSphere
	for name, rel := range map[string]func(a, b *geometry) bool{
		"ST_CONTAINS":   containsGeometry,
		"ST_WITHIN":     func(a, b *geometry) bool { return containsGeometry(b, a) },
		"ST_INTERSECTS": intersectsGeometry,
		"ST_DISJOINT":   func(a, b *geometry) bool { return !intersectsGeometry(a, b) },
		"ST_EQUALS":     func(a, b *geometry) bool { return coversGeometry(a, b) && coversGeometry(b, a) },
		"MBRCONTAINS":   mbrRelation(containsGeometry),
		"MBRWITHIN":     mbrRelation(func(a, b *geometry) bool { return containsGeometry(b, a) }),
		"MBRINTERSECTS": mbrRelation(intersectsGeometry),
		"MBRDISJOINT":   mbrRelation(func(a, b *geometry) bool { return !intersectsGeometry(a, b) }),
		"MBREQUALS":     mbrRelation(func(a, b *geometry) bool { return a.bounds() == b.bounds() }),
		"MBRCOVERS":     mbrRelation(coversGeometry),
		"MBRCOVEREDBY":  mbrRelation(func(a, b *geometry) bool { return coversGeometry(b, a) }),
		"MBRTOUCHES":    mbrRelation(touchesGeometry),
	} {
		h[name] = geomRelation(name, rel)
	}
	// ST_Touches is NULL for two point sets (they have no boundary).
	h["ST_TOUCHES"] = func(args []interface{}) (interface{}, error) {
		a, b, err := geomPair("ST_TOUCHES", args)
		if a == nil || err != nil {
			return nil, err
		}
		if geometryDimension(a) == 0 && geometryDimension(b) == 0 {
			return nil, nil
		}
		return geomRelation("ST_TOUCHES", touchesGeometry)(args)
	}
	h["ST_GEOHASH"] = stGeoHash
	h["ST_LATFROMGEOHASH"] = geoHashCoordinate("ST_LATFROMGEOHASH", 1)
	h["ST_LONGFROMGEOHASH"] = geoHashCoordinate("ST_LONGFROMGEOHASH", 0)
	h["ST_POINTFROMGEOHASH"] = stPointFromGeoHash
	h["ST_UNION"] = stUnion
	h["ST_INTERSECTION"] = stIntersection
	h["ST_DIFFERENCE"] = stDifference
	h["ST_SYMDIFFERENCE"] = stSymDifference
}

// --- argument helpers ---

// geomArg decodes a spatial argument; a NULL gives (nil, nil).
func geomArg(fn string, v interface{}) (*geometry, error) {
	if v == nil {
		return nil, nil
	}
	g, ok := parseGeometryValue(v)
	if !ok {
		return nil, errInvalidGIS(fn)
	}
	return g, nil
}

// sridArg reads an SRID argument, refusing unknown ones (3548).
func sridArg(v interface{}) (uint32, bool, error) {
	if v == nil {
		return 0, false, nil
	}
	f, ok := toFloat64(arithmeticOperand(v))
	if !ok || f < 0 || f > math.MaxUint32 {
		return 0, false, errUnknownSRID(0)
	}
	srid := uint32(f)
	if _, known := spatialReferenceSystems[srid]; !known {
		return 0, false, errUnknownSRID(srid)
	}
	return srid, true, nil
}

// longLatOption reports an 'axis-order=long-lat' option string.
func longLatOption(args []interface{}, i int) bool {
	if i >= len(args) || args[i] == nil {
		return false
	}
	s, _ := toString(args[i])
	return strings.Contains(strings.ReplaceAll(strings.ToLower(s), " ", ""), "axis-order=long-lat")
}

func geomUnary(fn string, f func(*geometry) (interface{}, error)) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("%s requires 1 argument", fn)
		}
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil {
			return nil, err
		}
		return f(g)
	}
}

func geomIndexed(fn string, f func(*geometry, int) interface{}) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("%s requires 2 arguments", fn)
		}
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil || args[1] == nil {
			return nil, err
		}
		n, _ := toFloat64(arithmeticOperand(args[1]))
		return f(g, int(n)), nil
	}
}

// geomPair decodes two spatial arguments of one SRID.
func geomPair(fn string, args []interface{}) (*geometry, *geometry, error) {
	if len(args) < 2 {
		return nil, nil, fmt.Errorf("%s requires 2 arguments", fn)
	}
	a, err := geomArg(fn, args[0])
	if err != nil {
		return nil, nil, err
	}
	b, err := geomArg(fn, args[1])
	if err != nil || a == nil || b == nil {
		return nil, nil, err
	}
	if a.srid != b.srid {
		return nil, nil, errSRIDMismatch(fn, a.srid, b.srid)
	}
	return a, b, nil
}

func geomRelation(fn string, rel func(a, b *geometry) bool) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		a, b, err := geomPair(fn, args)
		if a == nil || err != nil {
			return nil, err
		}
		if a.isEmpty() || b.isEmpty() {
			// MySQL: NULL with an empty argument, but two empty
			// geometries are equal.
			if fn == "ST_EQUALS" || fn == "MBREQUALS" {
				return boolInt(a.isEmpty() && b.isEmpty()), nil
			}
			return nil, nil
		}
		return boolInt(rel(a, b)), nil
	}
}

// mbrRelation applies rel to the two geometries' envelopes.
func mbrRelation(rel func(a, b *geometry) bool) func(a, b *geometry) bool {
	return func(a, b *geometry) bool {
		return rel(envelopeGeometry(a.bounds(), a.srid), envelopeGeometry(b.bounds(), b.srid))
	}
}

// --- constructors and conversions ---

func geomFromTextHandler(fn string, kind uint32) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || len(args) > 3 {
			return nil, fmt.Errorf("%s requires 1 to 3 arguments", fn)
		}
		if args[0] == nil {
			return nil, nil
		}
		srid := uint32(0)
		if len(args) > 1 {
			s, ok, err := sridArg(args[1])
			if err != nil || !ok {
				return nil, err
			}
			srid = s
		}
		text, _ := toString(args[0])
		g, ok := parseWKT(text, srid)
		if !ok {
			return nil, errInvalidGIS(fn)
		}
		if kind != 0 && g.kind != kind {
			return nil, errUnexpectedGeometryType(fn, g.kind)
		}
		if !longLatOption(args, 2) {
			g = g.fromSRSOrder()
		}
		if err := checkLatLong(fn, g); err != nil {
			return nil, err
		}
		return g.encode(), nil
	}
}

func geomFromWKBHandler(fn string, kind uint32) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || len(args) > 3 {
			return nil, fmt.Errorf("%s requires 1 to 3 arguments", fn)
		}
		if args[0] == nil {
			return nil, nil
		}
		srid := uint32(0)
		if len(args) > 1 {
			s, ok, err := sridArg(args[1])
			if err != nil || !ok {
				return nil, err
			}
			srid = s
		}
		raw, _ := toString(args[0])
		g, rest, ok := decodeWKB([]byte(raw), srid, 0)
		if !ok || len(rest) != 0 {
			// A geometry value (SRID + WKB) is accepted too, as MySQL
			// accepts its own geometries here.
			if v, isGeom := parseGeometryValue(raw); isGeom {
				g, ok = v, true
				g.srid = srid
			}
		}
		if !ok || g == nil {
			return nil, errInvalidGIS(fn)
		}
		if kind != 0 && g.kind != kind {
			return nil, fmt.Errorf("WKB value is a geometry of unexpected type %s in %s.", geometryTypeName(g.kind), strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3516)
		}
		if !longLatOption(args, 2) {
			g = g.fromSRSOrder()
		}
		if err := checkLatLong(fn, g); err != nil {
			return nil, err
		}
		return g.encode(), nil
	}
}

func geomFromGeoJSONHandler(args []interface{}) (interface{}, error) {
	const fn = "ST_GEOMFROMGEOJSON"
	if len(args) < 1 || len(args) > 3 {
		return nil, fmt.Errorf("%s requires 1 to 3 arguments", fn)
	}
	if args[0] == nil {
		return nil, nil
	}
	srid := uint32(4326)
	if len(args) > 2 {
		s, ok, err := sridArg(args[2])
		if err != nil || !ok {
			return nil, err
		}
		srid = s
	}
	text, _ := toString(args[0])
	g, ok := parseGeoJSON(text, srid)
	if !ok {
		return nil, errInvalidGIS(fn)
	}
	if err := checkLatLong(fn, g); err != nil {
		return nil, err
	}
	return g.encode(), nil
}

func pointConstructor(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("POINT requires 2 arguments")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	x, ok1 := toFloat64(arithmeticOperand(args[0]))
	y, ok2 := toFloat64(arithmeticOperand(args[1]))
	if !ok1 || !ok2 {
		return nil, errInvalidGIS("point")
	}
	return (&geometry{kind: geomPoint, pts: [][2]float64{{x, y}}}).encode(), nil
}

// collectionConstructor builds LINESTRING(pt, ...), POLYGON(ls, ...),
// MULTIPOINT(pt, ...) and the other constructors from geometries.
func collectionConstructor(fn string, kind uint32) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		g := &geometry{kind: kind}
		for i, a := range args {
			part, err := geomArg(fn, a)
			if err != nil {
				return nil, err
			}
			if part == nil {
				return nil, nil
			}
			if i == 0 {
				g.srid = part.srid
			} else if part.srid != g.srid {
				return nil, errSRIDMismatch(fn, g.srid, part.srid)
			}
			switch kind {
			case geomLineString:
				if part.kind != geomPoint {
					return nil, errInvalidGIS(fn)
				}
				g.pts = append(g.pts, part.pts[0])
			case geomPolygon:
				if part.kind != geomLineString {
					return nil, errInvalidGIS(fn)
				}
				g.rings = append(g.rings, part.pts)
			case geomGeometryCollection:
				g.parts = append(g.parts, part)
			default:
				if part.kind != kind-3 {
					return nil, errInvalidGIS(fn)
				}
				g.parts = append(g.parts, part)
			}
		}
		if !g.valid() {
			return nil, errInvalidGIS(fn)
		}
		return g.encode(), nil
	}
}

func stSRID(args []interface{}) (interface{}, error) {
	if len(args) < 1 || len(args) > 2 {
		return nil, fmt.Errorf("ST_SRID requires 1 or 2 arguments")
	}
	g, err := geomArg("ST_SRID", args[0])
	if g == nil || err != nil {
		return nil, err
	}
	if len(args) == 1 {
		return int64(g.srid), nil
	}
	srid, ok, err := sridArg(args[1])
	if err != nil || !ok {
		return nil, err
	}
	g.srid = srid
	if err := checkLatLong("ST_SRID", g); err != nil {
		return nil, err
	}
	return g.encode(), nil
}

func stAsText(fn string) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || len(args) > 2 {
			return nil, fmt.Errorf("%s requires 1 or 2 arguments", fn)
		}
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil {
			return nil, err
		}
		if !longLatOption(args, 1) {
			g = g.toSRSOrder()
		}
		return g.wkt(), nil
	}
}

func stAsBinary(fn string) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || len(args) > 2 {
			return nil, fmt.Errorf("%s requires 1 or 2 arguments", fn)
		}
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil {
			return nil, err
		}
		if !longLatOption(args, 1) {
			g = g.toSRSOrder()
		}
		return string(g.appendWKB(nil)), nil
	}
}

func stAsGeoJSON(args []interface{}) (interface{}, error) {
	const fn = "ST_ASGEOJSON"
	if len(args) < 1 || len(args) > 3 {
		return nil, fmt.Errorf("%s requires 1 to 3 arguments", fn)
	}
	g, err := geomArg(fn, args[0])
	if g == nil || err != nil {
		return nil, err
	}
	maxDecimals := -1
	if len(args) > 1 {
		if args[1] == nil {
			return nil, nil
		}
		f, _ := toFloat64(arithmeticOperand(args[1]))
		maxDecimals = int(f)
	}
	return g.geoJSON(maxDecimals), nil
}

// stCoordinate is ST_X/ST_Y (the first/second coordinate in the SRS's
// axis order) and ST_Latitude/ST_Longitude (geographic SRSs only); with
// a second argument it returns the point with that coordinate replaced.
func stCoordinate(fn string, internalAxis int, geographicOnly bool) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || len(args) > 2 {
			return nil, fmt.Errorf("%s requires 1 or 2 arguments", fn)
		}
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil {
			return nil, err
		}
		if g.kind != geomPoint {
			return nil, errInvalidGIS(fn)
		}
		if geographicOnly && !geographicSRID(g.srid) {
			return nil, errNotGeographic(fn, g.srid)
		}
		axis := internalAxis
		if !geographicOnly && geographicSRID(g.srid) {
			axis = 1 - axis // ST_X is the latitude of a geographic point
		}
		if len(args) == 1 {
			return g.pts[0][axis], nil
		}
		if args[1] == nil {
			return nil, nil
		}
		v, ok := toFloat64(arithmeticOperand(args[1]))
		if !ok {
			return nil, errInvalidGIS(fn)
		}
		g.pts[0][axis] = v
		if err := checkLatLong(fn, g); err != nil {
			return nil, err
		}
		return g.encode(), nil
	}
}

func stIsClosed(g *geometry) (interface{}, error) {
	switch g.kind {
	case geomLineString:
		return boolInt(g.pts[0] == g.pts[len(g.pts)-1]), nil
	case geomMultiLineString:
		for _, part := range g.parts {
			if part.pts[0] != part.pts[len(part.pts)-1] {
				return int64(0), nil
			}
		}
		return int64(1), nil
	}
	return nil, nil
}

func stNumInteriorRings(g *geometry) (interface{}, error) {
	if g.kind != geomPolygon {
		return nil, nil
	}
	return int64(len(g.rings) - 1), nil
}

// linePoint is point n (1-based) of a LINESTRING, from the end when
// fromEnd is set.
func linePoint(g *geometry, n int, fromEnd bool) interface{} {
	if g.kind != geomLineString || n < 1 || n > len(g.pts) {
		return nil
	}
	i := n - 1
	if fromEnd {
		i = len(g.pts) - n
	}
	return (&geometry{kind: geomPoint, srid: g.srid, pts: [][2]float64{g.pts[i]}}).encode()
}

func stMakeEnvelope(args []interface{}) (interface{}, error) {
	const fn = "ST_MAKEENVELOPE"
	a, b, err := geomPair(fn, args)
	if a == nil || err != nil {
		return nil, err
	}
	if a.kind != geomPoint || b.kind != geomPoint {
		return nil, errInvalidGIS(fn)
	}
	if geographicSRID(a.srid) {
		return nil, errSpatialNotSupported
	}
	p, q := a.pts[0], b.pts[0]
	box := [4]float64{math.Min(p[0], q[0]), math.Min(p[1], q[1]), math.Max(p[0], q[0]), math.Max(p[1], q[1])}
	return envelopeGeometry(box, a.srid).encode(), nil
}

// --- measurements ---

// wgs84 ellipsoid.
const (
	wgs84A = 6378137.0
	wgs84F = 1 / 298.257223563
)

// andoyerDistance is the geodesic distance in metres between two
// longitude/latitude points on the WGS 84 ellipsoid, by Andoyer's
// formula (Boost.Geometry's default geographic strategy, MySQL's).
func andoyerDistance(p, q [2]float64) float64 {
	// MySQL converts each coordinate to radians by the SRS's angular unit,
	// EPSG's degree (0.017453292519943278, not pi/180), before Boost
	// computes the distance.
	const rad = 0.017453292519943278
	lat1, lat2 := p[1]*rad, q[1]*rad
	dlon := q[0]*rad - p[0]*rad
	// Correctly rounded sin/cos/acos, as glibc's: Go's math package is
	// an ulp off where MySQL's digits are not.
	sin1, cos1 := preciseSin(lat1), preciseCos(lat1)
	sin2, cos2 := preciseSin(lat2), preciseCos(lat2)
	cosD := sin1*sin2 + cos1*cos2*preciseCos(dlon)
	cosD = math.Max(-1, math.Min(1, cosD))
	d := preciseAcos(cosD)
	if d == 0 {
		return 0
	}
	sinD := preciseSin(d)
	k := (sin1 - sin2) * (sin1 - sin2)
	l := (sin1 + sin2) * (sin1 + sin2)
	var hh, gg float64
	if 1-cosD != 0 {
		hh = (d + 3*sinD) / (1 - cosD)
	}
	if 1+cosD != 0 {
		gg = (d - 3*sinD) / (1 + cosD)
	}
	return wgs84A * (d - wgs84F/4*(hh*k+gg*l))
}

// lengthUnit is the multiplier converting metres to the unit an
// ST_Distance/ST_Length/ST_FrechetDistance/ST_HausdorffDistance argument
// names (1 without one; MySQL multiplies by 1 / the unit's length), and
// null for a NULL unit, which makes the result NULL.
func lengthUnit(fn string, g *geometry, args []interface{}, i int) (scale float64, null bool, err error) {
	if i >= len(args) {
		return 1, false, nil
	}
	if args[i] == nil {
		return 0, true, nil
	}
	name, _ := toString(args[i])
	if !geographicSRID(g.srid) && g.srid != 3857 && g.srid != 3395 {
		return 0, false, fmt.Errorf("The geometry passed to function %s is in SRID %d, which doesn't specify a length unit. Can't convert to '%s'.", strings.ToLower(fn), g.srid, name) //nolint:staticcheck // MySQL's message (3882)
	}
	factor, ok := spatialUnitFactor(name)
	if !ok {
		return 0, false, errUnknownUnit(name)
	}
	return 1 / factor, false, nil
}

func stLength(args []interface{}) (interface{}, error) {
	const fn = "ST_LENGTH"
	if len(args) < 1 || len(args) > 2 {
		return nil, fmt.Errorf("%s requires 1 or 2 arguments", fn)
	}
	g, err := geomArg(fn, args[0])
	if g == nil || err != nil {
		return nil, err
	}
	if g.kind != geomLineString && g.kind != geomMultiLineString {
		return nil, nil // MySQL: the length of a point or polygon is NULL
	}
	unit, null, err := lengthUnit(fn, g, args, 1)
	if null || err != nil {
		return nil, err
	}
	total := 0.0
	g.eachSegment(func(p, q [2]float64) {
		if geographicSRID(g.srid) {
			total += andoyerDistance(p, q)
		} else {
			total += math.Hypot(q[0]-p[0], q[1]-p[1])
		}
	}, false)
	return total * unit, nil
}

func stDistance(args []interface{}) (interface{}, error) {
	const fn = "ST_DISTANCE"
	if len(args) < 2 || len(args) > 3 {
		return nil, fmt.Errorf("%s requires 2 or 3 arguments", fn)
	}
	a, b, err := geomPair(fn, args)
	if a == nil || err != nil {
		return nil, err
	}
	if a.isEmpty() || b.isEmpty() {
		return nil, nil
	}
	unit, null, err := lengthUnit(fn, a, args, 2)
	if null || err != nil {
		return nil, err
	}
	if geographicSRID(a.srid) {
		pa, pb := a.pointsOnly(), b.pointsOnly()
		if pa == nil || pb == nil {
			return nil, errSpatialNotSupported
		}
		best := math.Inf(1)
		for _, p := range pa {
			for _, q := range pb {
				best = math.Min(best, andoyerDistance(p, q))
			}
		}
		return best * unit, nil
	}
	return cartesianDistance(a, b) * unit, nil
}

// sphereRadius is ST_Distance_Sphere's default radius: MySQL's 6370986 m
// for cartesian points, the ellipsoid's mean radius (2a+b)/3 for
// geographic ones.
func sphereRadius(srid uint32) float64 {
	if geographicSRID(srid) {
		b := wgs84A * (1 - wgs84F)
		return (2*wgs84A + b) / 3
	}
	return 6370986
}

func stDistanceSphere(args []interface{}) (interface{}, error) {
	const fn = "ST_DISTANCE_SPHERE"
	if len(args) < 2 || len(args) > 3 {
		return nil, fmt.Errorf("%s requires 2 or 3 arguments", fn)
	}
	a, b, err := geomPair(fn, args)
	if a == nil || err != nil {
		return nil, err
	}
	pa, pb := a.pointsOnly(), b.pointsOnly()
	if pa == nil || pb == nil {
		return nil, fmt.Errorf("%s(%s, %s) has not been implemented for geographic spatial reference systems.", strings.ToLower(fn), geometryTypeName(a.kind), geometryTypeName(b.kind)) //nolint:staticcheck // MySQL's message (3618)
	}
	radius := sphereRadius(a.srid)
	if len(args) > 2 {
		if args[2] == nil {
			return nil, nil
		}
		r, ok := toFloat64(arithmeticOperand(args[2]))
		if !ok || r <= 0 {
			return nil, fmt.Errorf("Invalid radius provided to function %s: Radius must be greater than zero.", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3711)
		}
		radius = r
	}
	check := &geometry{kind: geomMultiPoint, srid: 4326}
	for _, p := range append(append([][2]float64{}, pa...), pb...) {
		check.parts = append(check.parts, &geometry{kind: geomPoint, srid: 4326, pts: [][2]float64{p}})
	}
	if err := checkLatLong(fn, check); err != nil {
		return nil, err
	}
	rad := math.Pi / 180
	best := math.Inf(1)
	for _, p := range pa {
		for _, q := range pb {
			lat1, lat2 := p[1]*rad, q[1]*rad
			dlat, dlon := lat2-lat1, (q[0]-p[0])*rad
			h := math.Sin(dlat/2)*math.Sin(dlat/2) + math.Cos(lat1)*math.Cos(lat2)*math.Sin(dlon/2)*math.Sin(dlon/2)
			best = math.Min(best, 2*radius*math.Asin(math.Sqrt(math.Min(1, h))))
		}
	}
	return best, nil
}

// pointsOnly lists the points of a POINT or MULTIPOINT, else nil.
func (g *geometry) pointsOnly() [][2]float64 {
	switch g.kind {
	case geomPoint:
		return g.pts
	case geomMultiPoint:
		out := make([][2]float64, len(g.parts))
		for i, part := range g.parts {
			out[i] = part.pts[0]
		}
		return out
	}
	return nil
}

// --- planar geometry ---

// bounds is g's bounding box (min x, min y, max x, max y).
func (g *geometry) bounds() [4]float64 {
	box := [4]float64{math.Inf(1), math.Inf(1), math.Inf(-1), math.Inf(-1)}
	g.eachPoint(func(p [2]float64) {
		box[0], box[1] = math.Min(box[0], p[0]), math.Min(box[1], p[1])
		box[2], box[3] = math.Max(box[2], p[0]), math.Max(box[3], p[1])
	})
	return box
}

// envelopeGeometry is a bounding box as MySQL's ST_Envelope returns it: a
// POINT or LINESTRING when it is degenerate, else a POLYGON.
func envelopeGeometry(box [4]float64, srid uint32) *geometry {
	minX, minY, maxX, maxY := box[0], box[1], box[2], box[3]
	switch {
	case minX == maxX && minY == maxY:
		return &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{{minX, minY}}}
	case minX == maxX || minY == maxY:
		return &geometry{kind: geomLineString, srid: srid, pts: [][2]float64{{minX, minY}, {maxX, maxY}}}
	}
	return &geometry{kind: geomPolygon, srid: srid, rings: [][][2]float64{{{minX, minY}, {maxX, minY}, {maxX, maxY}, {minX, maxY}, {minX, minY}}}}
}

// eachSegment calls fn with the segments of g's lines (and of its polygon
// rings when rings is set).
func (g *geometry) eachSegment(fn func(p, q [2]float64), rings bool) {
	if g.kind == geomLineString {
		for i := 1; i < len(g.pts); i++ {
			fn(g.pts[i-1], g.pts[i])
		}
	}
	if rings {
		for _, r := range g.rings {
			for i := 1; i < len(r); i++ {
				fn(r[i-1], r[i])
			}
		}
	}
	for _, part := range g.parts {
		part.eachSegment(fn, rings)
	}
}

// flat lists g's points (POINT members), segments (lines and polygon
// rings) and polygons.
type flatGeometry struct {
	points   [][2]float64
	segments [][2][2]float64
	polygons []*geometry
	vertices [][2]float64 // every line and ring vertex
}

func (g *geometry) flatten() *flatGeometry {
	f := &flatGeometry{}
	var walk func(*geometry)
	walk = func(x *geometry) {
		switch x.kind {
		case geomPoint:
			f.points = append(f.points, x.pts[0])
		case geomLineString:
			for i := range x.pts {
				f.vertices = append(f.vertices, x.pts[i])
				if i > 0 {
					f.segments = append(f.segments, [2][2]float64{x.pts[i-1], x.pts[i]})
				}
			}
		case geomPolygon:
			f.polygons = append(f.polygons, x)
			for _, r := range x.rings {
				for i := range r {
					f.vertices = append(f.vertices, r[i])
					if i > 0 {
						f.segments = append(f.segments, [2][2]float64{r[i-1], r[i]})
					}
				}
			}
		}
		for _, part := range x.parts {
			walk(part)
		}
	}
	walk(g)
	return f
}

const (
	locOutside = iota
	locBoundary
	locInside
)

const geomEpsilon = 1e-12

// onSegment reports whether p lies on segment ab.
func onSegment(p, a, b [2]float64) bool {
	cross := (b[0]-a[0])*(p[1]-a[1]) - (b[1]-a[1])*(p[0]-a[0])
	scale := math.Max(1, math.Max(math.Abs(b[0]-a[0]), math.Abs(b[1]-a[1])))
	if math.Abs(cross) > geomEpsilon*scale*scale {
		return false
	}
	return p[0] >= math.Min(a[0], b[0])-geomEpsilon && p[0] <= math.Max(a[0], b[0])+geomEpsilon &&
		p[1] >= math.Min(a[1], b[1])-geomEpsilon && p[1] <= math.Max(a[1], b[1])+geomEpsilon
}

// ringLocation places p against a closed ring.
func ringLocation(p [2]float64, ring [][2]float64) int {
	inside := false
	for i := 1; i < len(ring); i++ {
		a, b := ring[i-1], ring[i]
		if onSegment(p, a, b) {
			return locBoundary
		}
		if (a[1] > p[1]) != (b[1] > p[1]) {
			x := a[0] + (p[1]-a[1])*(b[0]-a[0])/(b[1]-a[1])
			if p[0] < x {
				inside = !inside
			}
		}
	}
	if inside {
		return locInside
	}
	return locOutside
}

// polygonLocation places p against a polygon with holes.
func polygonLocation(p [2]float64, poly *geometry) int {
	loc := ringLocation(p, poly.rings[0])
	if loc != locInside {
		return loc
	}
	for _, hole := range poly.rings[1:] {
		switch ringLocation(p, hole) {
		case locBoundary:
			return locBoundary
		case locInside:
			return locOutside
		}
	}
	return locInside
}

// location places p against g: inside its interior, on its boundary or
// outside. A point is interior to a POINT it equals; a line's end points
// are its boundary.
func location(p [2]float64, f *flatGeometry) int {
	best := locOutside
	for _, poly := range f.polygons {
		switch polygonLocation(p, poly) {
		case locInside:
			return locInside
		case locBoundary:
			best = locBoundary
		}
	}
	for _, q := range f.points {
		if q == p {
			return locInside
		}
	}
	for _, s := range f.segments {
		if onSegment(p, s[0], s[1]) {
			if best == locOutside {
				best = locInside // a line's interior; ring segments are handled above
			}
		}
	}
	return best
}

// segmentsCross reports a proper crossing of segments ab and cd (each
// passing through the other's interior).
func segmentsCross(a, b, c, d [2]float64) bool {
	o := func(p, q, r [2]float64) float64 { return (q[0]-p[0])*(r[1]-p[1]) - (q[1]-p[1])*(r[0]-p[0]) }
	d1, d2 := o(c, d, a), o(c, d, b)
	d3, d4 := o(a, b, c), o(a, b, d)
	return ((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0))
}

func segmentsIntersect(a, b, c, d [2]float64) bool {
	return segmentsCross(a, b, c, d) || onSegment(a, c, d) || onSegment(b, c, d) || onSegment(c, a, b) || onSegment(d, a, b)
}

// intersectsGeometry reports whether a and b share a point.
func intersectsGeometry(a, b *geometry) bool {
	fa, fb := a.flatten(), b.flatten()
	for _, p := range append(append([][2]float64{}, fa.points...), fa.vertices...) {
		if location(p, fb) != locOutside {
			return true
		}
	}
	for _, p := range append(append([][2]float64{}, fb.points...), fb.vertices...) {
		if location(p, fa) != locOutside {
			return true
		}
	}
	for _, s := range fa.segments {
		for _, t := range fb.segments {
			if segmentsIntersect(s[0], s[1], t[0], t[1]) {
				return true
			}
		}
	}
	return false
}

// samplePoints lists points that stand for g: its points and vertices
// and the midpoints of its segments.
func (f *flatGeometry) samplePoints() [][2]float64 {
	out := append(append([][2]float64{}, f.points...), f.vertices...)
	for _, s := range f.segments {
		out = append(out, [2]float64{(s[0][0] + s[1][0]) / 2, (s[0][1] + s[1][1]) / 2})
	}
	return out
}

// coversGeometry reports that no point of b lies outside a (sampled at
// b's points, vertices and segment midpoints; b's segments may not cross
// a's boundary, and a's boundary may not run through b's interior).
func coversGeometry(a, b *geometry) bool {
	fa, fb := a.flatten(), b.flatten()
	for _, p := range fb.samplePoints() {
		if location(p, fa) == locOutside {
			return false
		}
	}
	if len(fa.polygons) > 0 {
		for _, s := range fb.segments {
			for _, t := range fa.segments {
				if segmentsCross(s[0], s[1], t[0], t[1]) {
					return false
				}
			}
		}
	}
	// a's boundary passing through b's interior (a hole of a inside b)
	// leaves part of b outside a.
	if len(fa.polygons) > 0 && len(fb.polygons) > 0 {
		for _, p := range fa.samplePoints() {
			if location(p, fb) == locInside {
				return false
			}
		}
	}
	return true
}

// containsGeometry is ST_Contains: a covers b and some point of b is in
// a's interior.
func containsGeometry(a, b *geometry) bool {
	if !coversGeometry(a, b) {
		return false
	}
	fa, fb := a.flatten(), b.flatten()
	for _, p := range fb.samplePoints() {
		if location(p, fa) == locInside {
			return true
		}
	}
	// A polygon inside a polygon may touch it only at sampled points.
	if len(fb.polygons) > 0 {
		if c, ok := b.centroid(); ok && location(c, fa) == locInside {
			return true
		}
	}
	return false
}

// touchesGeometry is ST_Touches: a and b meet only on boundaries.
func touchesGeometry(a, b *geometry) bool {
	if !intersectsGeometry(a, b) {
		return false
	}
	// Points have no boundary: they touch when none is in the other's
	// interior and one is on its boundary (a line's odd endpoints).
	if da, db := geometryDimension(a), geometryDimension(b); da == 0 || db == 0 {
		if da == 0 && db == 0 {
			return false
		}
		pts, other, dim := a, b, db
		if db == 0 {
			pts, other, dim = b, a, da
		}
		fo := other.flatten()
		onBoundary := false
		for _, p := range pts.flatten().points {
			switch pointLocationOGC(p, other, fo, dim) {
			case locInside:
				return false
			case locBoundary:
				onBoundary = true
			}
		}
		return onBoundary
	}
	fa, fb := a.flatten(), b.flatten()
	interior := func(f, other *flatGeometry) bool {
		for _, p := range f.samplePoints() {
			if location(p, other) == locInside && (len(f.polygons) > 0 || len(f.segments) > 0 || len(other.polygons) > 0) {
				if len(other.polygons) == 0 && len(other.segments) > 0 {
					continue // on a line's interior counts below
				}
				return true
			}
		}
		return false
	}
	return !interior(fa, fb) && !interior(fb, fa)
}

// pointSegmentDistance is the distance from p to segment ab.
func pointSegmentDistance(p, a, b [2]float64) float64 {
	dx, dy := b[0]-a[0], b[1]-a[1]
	if dx == 0 && dy == 0 {
		return math.Hypot(p[0]-a[0], p[1]-a[1])
	}
	t := ((p[0]-a[0])*dx + (p[1]-a[1])*dy) / (dx*dx + dy*dy)
	t = math.Max(0, math.Min(1, t))
	return math.Hypot(p[0]-(a[0]+t*dx), p[1]-(a[1]+t*dy))
}

// cartesianDistance is the minimum planar distance between a and b.
func cartesianDistance(a, b *geometry) float64 {
	if intersectsGeometry(a, b) {
		return 0
	}
	fa, fb := a.flatten(), b.flatten()
	best := math.Inf(1)
	for _, p := range fa.points {
		for _, q := range fb.points {
			best = math.Min(best, math.Hypot(p[0]-q[0], p[1]-q[1]))
		}
		for _, s := range fb.segments {
			best = math.Min(best, pointSegmentDistance(p, s[0], s[1]))
		}
	}
	for _, q := range fb.points {
		for _, s := range fa.segments {
			best = math.Min(best, pointSegmentDistance(q, s[0], s[1]))
		}
	}
	for _, s := range fa.segments {
		for _, t := range fb.segments {
			best = math.Min(best, math.Min(
				math.Min(pointSegmentDistance(s[0], t[0], t[1]), pointSegmentDistance(s[1], t[0], t[1])),
				math.Min(pointSegmentDistance(t[0], s[0], s[1]), pointSegmentDistance(t[1], s[0], s[1]))))
		}
	}
	return best
}

// ringArea is a ring's signed area (shoelace).
func ringArea(r [][2]float64) float64 {
	sum := 0.0
	for i := 1; i < len(r); i++ {
		sum += r[i-1][0]*r[i][1] - r[i][0]*r[i-1][1]
	}
	return sum / 2
}

// area is the planar area of g's polygons, holes subtracted.
func (g *geometry) area() float64 {
	total := 0.0
	if g.kind == geomPolygon {
		total += math.Abs(ringArea(g.rings[0]))
		for _, hole := range g.rings[1:] {
			total -= math.Abs(ringArea(hole))
		}
	}
	for _, part := range g.parts {
		total += part.area()
	}
	return total
}

// dimension is ST_Dimension: 0 for points, 1 for lines, 2 for polygons.
func (g *geometry) dimension() int {
	switch g.kind {
	case geomPoint, geomMultiPoint:
		return 0
	case geomLineString, geomMultiLineString:
		return 1
	case geomPolygon, geomMultiPolygon:
		return 2
	}
	d := -1
	for _, part := range g.parts {
		if pd := part.dimension(); pd > d {
			d = pd
		}
	}
	return d
}

// simpleRings is ST_IsValid's check: structure, and no ring crossing
// itself.
func (g *geometry) simpleRings() bool {
	if !g.valid() {
		return false
	}
	for _, r := range g.rings {
		for i := 1; i < len(r); i++ {
			for j := i + 2; j < len(r); j++ {
				if i == 1 && j == len(r)-1 {
					continue // the closing segment meets the first
				}
				if segmentsCross(r[i-1], r[i], r[j-1], r[j]) {
					return false
				}
			}
		}
	}
	for _, part := range g.parts {
		if !part.simpleRings() {
			return false
		}
	}
	return true
}

// centroid is ST_Centroid over g's highest dimension.
func (g *geometry) centroid() ([2]float64, bool) {
	f := g.flatten()
	switch {
	case len(f.polygons) > 0:
		var cx, cy, total float64
		for _, poly := range f.polygons {
			for k, r := range poly.rings {
				sign := 1.0
				if k > 0 {
					sign = -1
				}
				a := ringArea(r)
				if a == 0 {
					continue
				}
				var x, y float64
				for i := 1; i < len(r); i++ {
					c := r[i-1][0]*r[i][1] - r[i][0]*r[i-1][1]
					x += (r[i-1][0] + r[i][0]) * c
					y += (r[i-1][1] + r[i][1]) * c
				}
				x, y = x/(6*a), y/(6*a)
				w := sign * math.Abs(a)
				cx += x * w
				cy += y * w
				total += w
			}
		}
		if total == 0 {
			return [2]float64{}, false
		}
		return [2]float64{cx / total, cy / total}, true
	case len(f.segments) > 0:
		var cx, cy, total float64
		for _, s := range f.segments {
			l := math.Hypot(s[1][0]-s[0][0], s[1][1]-s[0][1])
			cx += (s[0][0] + s[1][0]) / 2 * l
			cy += (s[0][1] + s[1][1]) / 2 * l
			total += l
		}
		if total == 0 {
			return f.segments[0][0], true
		}
		return [2]float64{cx / total, cy / total}, true
	case len(f.points) > 0:
		var cx, cy float64
		for _, p := range f.points {
			cx += p[0]
			cy += p[1]
		}
		n := float64(len(f.points))
		return [2]float64{cx / n, cy / n}, true
	}
	return [2]float64{}, false
}

// --- geohash ---

const geoHashAlphabet = "0123456789bcdefghjkmnpqrstuvwxyz"

func stGeoHash(args []interface{}) (interface{}, error) {
	const fn = "ST_GEOHASH"
	var lon, lat, n float64
	switch len(args) {
	case 2:
		g, err := geomArg(fn, args[0])
		if g == nil || err != nil || args[1] == nil {
			return nil, err
		}
		if g.kind != geomPoint {
			return nil, errInvalidGIS(fn)
		}
		lon, lat = g.pts[0][0], g.pts[0][1]
		n, _ = toFloat64(arithmeticOperand(args[1]))
	case 3:
		if args[0] == nil || args[1] == nil || args[2] == nil {
			return nil, nil
		}
		lon, _ = toFloat64(arithmeticOperand(args[0]))
		lat, _ = toFloat64(arithmeticOperand(args[1]))
		n, _ = toFloat64(arithmeticOperand(args[2]))
	default:
		return nil, fmt.Errorf("%s requires 2 or 3 arguments", fn)
	}
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return nil, fmt.Errorf("Incorrect latitude value: '%v' for function %s", lat, strings.ToLower(fn)) //nolint:staticcheck // MySQL's 1210 wording
	}
	length := int(n)
	if length < 1 || length > 100 {
		return nil, fmt.Errorf("Incorrect max length value: '%d' for function %s", length, strings.ToLower(fn)) //nolint:staticcheck // MySQL's 1210 wording
	}
	latR, lonR := [2]float64{-90, 90}, [2]float64{-180, 180}
	var sb strings.Builder
	even, bit, ch := true, 0, 0
	for sb.Len() < length {
		r, v := &latR, lat
		if even {
			r, v = &lonR, lon
		}
		mid := (r[0] + r[1]) / 2
		ch <<= 1
		if v >= mid {
			ch |= 1
			r[0] = mid
		} else {
			r[1] = mid
		}
		even = !even
		if bit++; bit == 5 {
			sb.WriteByte(geoHashAlphabet[ch])
			bit, ch = 0, 0
		}
	}
	return sb.String(), nil
}

// decodeGeoHash returns a geohash's longitude and latitude intervals.
func decodeGeoHash(fn string, v interface{}) ([2]float64, [2]float64, error) {
	s, _ := toString(v)
	latR, lonR := [2]float64{-90, 90}, [2]float64{-180, 180}
	if s == "" {
		return lonR, latR, fmt.Errorf("Incorrect geohash value: '%s' for function %s", s, strings.ToLower(fn)) //nolint:staticcheck // MySQL's 1411 wording
	}
	even := true
	for i := 0; i < len(s); i++ {
		idx := strings.IndexByte(geoHashAlphabet, s[i]|0x20)
		if idx < 0 {
			return lonR, latR, fmt.Errorf("Incorrect geohash value: '%s' for function %s", s, strings.ToLower(fn)) //nolint:staticcheck // MySQL's 1411 wording
		}
		for b := 4; b >= 0; b-- {
			r := &latR
			if even {
				r = &lonR
			}
			mid := (r[0] + r[1]) / 2
			if idx>>uint(b)&1 == 1 {
				r[0] = mid
			} else {
				r[1] = mid
			}
			even = !even
		}
	}
	return lonR, latR, nil
}

// simplestInRange is MySQL's geohash coordinate: the number with the
// fewest decimals inside the cell.
func simplestInRange(r [2]float64) float64 {
	for d := 0; d <= 15; d++ {
		scale := math.Pow(10, float64(d))
		v := math.Round((r[0]+r[1])/2*scale) / scale
		if v >= r[0] && v <= r[1] {
			return v
		}
	}
	return (r[0] + r[1]) / 2
}

func geoHashCoordinate(fn string, axis int) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("%s requires 1 argument", fn)
		}
		if args[0] == nil {
			return nil, nil
		}
		lonR, latR, err := decodeGeoHash(fn, args[0])
		if err != nil {
			return nil, err
		}
		if axis == 1 {
			return simplestInRange(latR), nil
		}
		return simplestInRange(lonR), nil
	}
}

func stPointFromGeoHash(args []interface{}) (interface{}, error) {
	const fn = "ST_POINTFROMGEOHASH"
	if len(args) != 2 {
		return nil, fmt.Errorf("%s requires 2 arguments", fn)
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	srid, _, err := sridArg(args[1])
	if err != nil {
		return nil, err
	}
	lonR, latR, err := decodeGeoHash(fn, args[0])
	if err != nil {
		return nil, err
	}
	return (&geometry{kind: geomPoint, srid: srid, pts: [][2]float64{{simplestInRange(lonR), simplestInRange(latR)}}}).encode(), nil
}
