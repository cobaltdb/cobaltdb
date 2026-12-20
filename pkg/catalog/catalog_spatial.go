package catalog

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Spatial values (POINT, GEOMETRY, ... columns and the ST_ functions) use
// MySQL's internal format: a 4-byte little-endian SRID followed by the
// geometry's little-endian WKB. A geographic SRS (SRID 4326 and the other
// geographic EPSG codes in spatialReferenceSystems) stores longitude as X
// and latitude as Y, as MySQL does, while WKT and WKB input and output use
// the SRS's axis order (latitude first); GeoJSON is always longitude
// first. Computations are cartesian, except that ST_Distance and
// ST_Length between geographic points use the WGS 84 ellipsoid (Andoyer's
// formula, Boost.Geometry's default and MySQL's), and ST_Distance_Sphere
// uses a sphere.

// WKB geometry type codes.
const (
	geomPoint              = 1
	geomLineString         = 2
	geomPolygon            = 3
	geomMultiPoint         = 4
	geomMultiLineString    = 5
	geomMultiPolygon       = 6
	geomGeometryCollection = 7
)

// geometry is a decoded spatial value. Points hold internal coordinates
// (longitude, latitude for a geographic SRS).
type geometry struct {
	kind  uint32
	srid  uint32
	pts   [][2]float64   // POINT (one), LINESTRING
	rings [][][2]float64 // POLYGON
	parts []*geometry    // MULTI* and GEOMETRYCOLLECTION members
}

// spatialSRS describes the spatial reference systems CobaltDB knows.
type spatialSRS struct {
	name       string
	geographic bool
}

// spatialReferenceSystems are the SRIDs geometries may carry: the
// cartesian plane (0), the common geographic systems and a few projected
// ones. MySQL knows every EPSG code; another SRID is 3548 here.
var spatialReferenceSystems = map[uint32]spatialSRS{
	0:     {name: "", geographic: false},
	4326:  {name: "WGS 84", geographic: true},
	4258:  {name: "ETRS89", geographic: true},
	4269:  {name: "NAD83", geographic: true},
	4267:  {name: "NAD27", geographic: true},
	4283:  {name: "GDA94", geographic: true},
	4617:  {name: "NAD83(CSRS)", geographic: true},
	3857:  {name: "WGS 84 / Pseudo-Mercator"},
	3395:  {name: "WGS 84 / World Mercator"},
	2154:  {name: "RGF93 v1 / Lambert-93"},
	27700: {name: "OSGB36 / British National Grid"},
}

func init() {
	for zone := uint32(1); zone <= 60; zone++ {
		spatialReferenceSystems[32600+zone] = spatialSRS{name: fmt.Sprintf("WGS 84 / UTM zone %dN", zone)}
		spatialReferenceSystems[32700+zone] = spatialSRS{name: fmt.Sprintf("WGS 84 / UTM zone %dS", zone)}
	}
}

// geographicSRID reports a geographic SRS (latitude-longitude axes).
func geographicSRID(srid uint32) bool {
	return spatialReferenceSystems[srid].geographic
}

// Spatial errors, worded as MySQL's.
func errInvalidGIS(fn string) error {
	return fmt.Errorf("Invalid GIS data provided to function %s.", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3037)
}

func errUnknownSRID(srid uint32) error {
	return fmt.Errorf("There's no spatial reference system with SRID %d.", srid) //nolint:staticcheck // MySQL's message (3548)
}

func errSRIDMismatch(fn string, a, b uint32) error {
	return fmt.Errorf("Binary geometry function %s given two geometries of different srids: %d and %d, which should have been identical.", strings.ToLower(fn), a, b) //nolint:staticcheck // MySQL's message (3033)
}

func errNotGeographic(fn string, srid uint32) error {
	return fmt.Errorf("Function %s is only defined for geographic spatial reference systems, but one of its arguments is in SRID %d, which is not geographic.", strings.ToLower(fn), srid) //nolint:staticcheck // MySQL's message (3726)
}

func errUnexpectedGeometryType(fn string, kind uint32) error {
	return fmt.Errorf("WKT value is a geometry of unexpected type %s in %s.", geometryTypeName(kind), strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3516)
}

var errSpatialNotSupported = errors.New("this spatial operation is not supported for geographic geometries")

// checkLatLong refuses coordinates outside a geographic SRS's ranges
// (latitude [-90, 90], longitude (-180, 180]), as MySQL does.
func checkLatLong(fn string, g *geometry) error {
	if !geographicSRID(g.srid) {
		return nil
	}
	var err error
	g.eachPoint(func(p [2]float64) {
		if err != nil {
			return
		}
		lon, lat := p[0], p[1]
		if lat < -90 || lat > 90 {
			err = fmt.Errorf("Latitude %f is out of range in function %s. It must be within [-90.000000, 90.000000].", lat, strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3617)
		} else if lon <= -180 || lon > 180 {
			err = fmt.Errorf("Longitude %f is out of range in function %s. It must be within (-180.000000, 180.000000].", lon, strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3616)
		}
	})
	return err
}

// eachPoint calls fn with every coordinate of g.
func (g *geometry) eachPoint(fn func([2]float64)) {
	for _, p := range g.pts {
		fn(p)
	}
	for _, r := range g.rings {
		for _, p := range r {
			fn(p)
		}
	}
	for _, part := range g.parts {
		part.eachPoint(fn)
	}
}

// mapPoints returns a copy of g with every coordinate passed through fn.
func (g *geometry) mapPoints(fn func([2]float64) [2]float64) *geometry {
	out := &geometry{kind: g.kind, srid: g.srid}
	for _, p := range g.pts {
		out.pts = append(out.pts, fn(p))
	}
	for _, r := range g.rings {
		ring := make([][2]float64, len(r))
		for i, p := range r {
			ring[i] = fn(p)
		}
		out.rings = append(out.rings, ring)
	}
	for _, part := range g.parts {
		out.parts = append(out.parts, part.mapPoints(fn))
	}
	return out
}

func swapAxes(p [2]float64) [2]float64 { return [2]float64{p[1], p[0]} }

// toSRSOrder converts internal coordinates to the SRS's axis order
// (latitude first for a geographic SRS), and fromSRSOrder back.
func (g *geometry) toSRSOrder() *geometry {
	if !geographicSRID(g.srid) {
		return g
	}
	return g.mapPoints(swapAxes)
}

func (g *geometry) fromSRSOrder() *geometry { return g.toSRSOrder() }

// isEmpty reports an empty geometry collection.
func (g *geometry) isEmpty() bool {
	return g.kind == geomGeometryCollection && len(g.parts) == 0
}

// geometryTypeName is ST_GeometryType's name of a WKB type.
func geometryTypeName(kind uint32) string {
	switch kind {
	case geomPoint:
		return "POINT"
	case geomLineString:
		return "LINESTRING"
	case geomPolygon:
		return "POLYGON"
	case geomMultiPoint:
		return "MULTIPOINT"
	case geomMultiLineString:
		return "MULTILINESTRING"
	case geomMultiPolygon:
		return "MULTIPOLYGON"
	case geomGeometryCollection:
		return "GEOMCOLLECTION"
	}
	return "GEOMETRY"
}

// --- internal format and WKB ---

// encode is g in MySQL's internal format (SRID + WKB).
func (g *geometry) encode() string {
	buf := make([]byte, 4, 64)
	binary.LittleEndian.PutUint32(buf, g.srid)
	return string(g.appendWKB(buf))
}

// appendWKB appends g's little-endian WKB with its coordinates as held.
func (g *geometry) appendWKB(buf []byte) []byte {
	buf = append(buf, 1)
	buf = binary.LittleEndian.AppendUint32(buf, g.kind)
	point := func(p [2]float64) {
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(p[0]))
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(p[1]))
	}
	switch g.kind {
	case geomPoint:
		point(g.pts[0])
	case geomLineString:
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(g.pts))) // #nosec G115 -- bounded by the input size
		for _, p := range g.pts {
			point(p)
		}
	case geomPolygon:
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(g.rings))) // #nosec G115 -- bounded by the input size
		for _, r := range g.rings {
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(r))) // #nosec G115 -- bounded by the input size
			for _, p := range r {
				point(p)
			}
		}
	default:
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(g.parts))) // #nosec G115 -- bounded by the input size
		for _, part := range g.parts {
			buf = part.appendWKB(buf)
		}
	}
	return buf
}

// maxGeometryDepth bounds nested geometry collections.
const maxGeometryDepth = 32

// decodeWKB reads one WKB geometry from b, returning the bytes after it.
func decodeWKB(b []byte, srid uint32, depth int) (*geometry, []byte, bool) {
	if len(b) < 5 || depth > maxGeometryDepth {
		return nil, nil, false
	}
	var order binary.ByteOrder = binary.LittleEndian
	switch b[0] {
	case 0:
		order = binary.BigEndian
	case 1:
	default:
		return nil, nil, false
	}
	kind := order.Uint32(b[1:5])
	b = b[5:]
	g := &geometry{kind: kind, srid: srid}
	readCount := func() (int, bool) {
		if len(b) < 4 {
			return 0, false
		}
		n := order.Uint32(b)
		b = b[4:]
		if uint64(n) > uint64(len(b)) { // every element takes bytes
			return 0, false
		}
		return int(n), true
	}
	readPoint := func() ([2]float64, bool) {
		if len(b) < 16 {
			return [2]float64{}, false
		}
		p := [2]float64{math.Float64frombits(order.Uint64(b)), math.Float64frombits(order.Uint64(b[8:]))}
		b = b[16:]
		if math.IsNaN(p[0]) || math.IsNaN(p[1]) || math.IsInf(p[0], 0) || math.IsInf(p[1], 0) {
			return p, false
		}
		return p, true
	}
	switch kind {
	case geomPoint:
		p, ok := readPoint()
		if !ok {
			return nil, nil, false
		}
		g.pts = [][2]float64{p}
	case geomLineString:
		n, ok := readCount()
		if !ok {
			return nil, nil, false
		}
		for i := 0; i < n; i++ {
			p, ok := readPoint()
			if !ok {
				return nil, nil, false
			}
			g.pts = append(g.pts, p)
		}
	case geomPolygon:
		n, ok := readCount()
		if !ok {
			return nil, nil, false
		}
		for i := 0; i < n; i++ {
			m, ok := readCount()
			if !ok {
				return nil, nil, false
			}
			ring := make([][2]float64, 0, m)
			for j := 0; j < m; j++ {
				p, ok := readPoint()
				if !ok {
					return nil, nil, false
				}
				ring = append(ring, p)
			}
			g.rings = append(g.rings, ring)
		}
	case geomMultiPoint, geomMultiLineString, geomMultiPolygon, geomGeometryCollection:
		n, ok := readCount()
		if !ok {
			return nil, nil, false
		}
		for i := 0; i < n; i++ {
			part, rest, ok := decodeWKB(b, srid, depth+1)
			if !ok || (kind != geomGeometryCollection && part.kind != kind-3) {
				return nil, nil, false
			}
			g.parts = append(g.parts, part)
			b = rest
		}
	default:
		return nil, nil, false
	}
	if !g.valid() {
		return nil, nil, false
	}
	return g, b, true
}

// valid reports MySQL's structural rules: a LINESTRING has two points or
// more, a POLYGON ring four or more and is closed, MULTI* are not empty.
func (g *geometry) valid() bool {
	switch g.kind {
	case geomPoint:
		return len(g.pts) == 1
	case geomLineString:
		return len(g.pts) >= 2
	case geomPolygon:
		if len(g.rings) == 0 {
			return false
		}
		for _, r := range g.rings {
			if len(r) < 4 || r[0] != r[len(r)-1] {
				return false
			}
		}
		return true
	case geomMultiPoint, geomMultiLineString, geomMultiPolygon:
		return len(g.parts) > 0
	}
	return true
}

// parseGeometryValue decodes a spatial value in the internal format.
func parseGeometryValue(v interface{}) (*geometry, bool) {
	var b []byte
	switch x := v.(type) {
	case string:
		b = []byte(x)
	case []byte:
		b = x
	case StringBox:
		b = []byte(x.String())
	default:
		return nil, false
	}
	if len(b) < 9 {
		return nil, false
	}
	srid := binary.LittleEndian.Uint32(b)
	if _, known := spatialReferenceSystems[srid]; !known {
		return nil, false
	}
	g, rest, ok := decodeWKB(b[4:], srid, 0)
	if !ok || len(rest) != 0 {
		return nil, false
	}
	return g, true
}

// --- WKT ---

type wktParser struct {
	s   string
	pos int
}

func (p *wktParser) skipSpace() {
	for p.pos < len(p.s) && (p.s[p.pos] == ' ' || p.s[p.pos] == '\t' || p.s[p.pos] == '\n' || p.s[p.pos] == '\r') {
		p.pos++
	}
}

func (p *wktParser) word() string {
	p.skipSpace()
	start := p.pos
	for p.pos < len(p.s) && (p.s[p.pos] >= 'A' && p.s[p.pos] <= 'Z' || p.s[p.pos] >= 'a' && p.s[p.pos] <= 'z') {
		p.pos++
	}
	return strings.ToUpper(p.s[start:p.pos])
}

func (p *wktParser) eat(c byte) bool {
	p.skipSpace()
	if p.pos < len(p.s) && p.s[p.pos] == c {
		p.pos++
		return true
	}
	return false
}

func (p *wktParser) number() (float64, bool) {
	p.skipSpace()
	start := p.pos
	for p.pos < len(p.s) && strings.IndexByte("+-.0123456789eE", p.s[p.pos]) >= 0 {
		p.pos++
	}
	f, err := strconv.ParseFloat(p.s[start:p.pos], 64)
	if err != nil || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func (p *wktParser) point() ([2]float64, bool) {
	x, ok := p.number()
	if !ok {
		return [2]float64{}, false
	}
	y, ok := p.number()
	return [2]float64{x, y}, ok
}

// pointList reads "(x y, x y, ...)".
func (p *wktParser) pointList() ([][2]float64, bool) {
	if !p.eat('(') {
		return nil, false
	}
	var pts [][2]float64
	for {
		pt, ok := p.point()
		if !ok {
			return nil, false
		}
		pts = append(pts, pt)
		if p.eat(')') {
			return pts, true
		}
		if !p.eat(',') {
			return nil, false
		}
	}
}

// ringList reads "((...), (...))".
func (p *wktParser) ringList() ([][][2]float64, bool) {
	if !p.eat('(') {
		return nil, false
	}
	var rings [][][2]float64
	for {
		r, ok := p.pointList()
		if !ok {
			return nil, false
		}
		rings = append(rings, r)
		if p.eat(')') {
			return rings, true
		}
		if !p.eat(',') {
			return nil, false
		}
	}
}

func (p *wktParser) geometry(srid uint32, depth int) (*geometry, bool) {
	if depth > maxGeometryDepth {
		return nil, false
	}
	name := p.word()
	g := &geometry{srid: srid}
	switch name {
	case "POINT":
		g.kind = geomPoint
		if !p.eat('(') {
			return nil, false
		}
		pt, ok := p.point()
		if !ok || !p.eat(')') {
			return nil, false
		}
		g.pts = [][2]float64{pt}
	case "LINESTRING":
		g.kind = geomLineString
		pts, ok := p.pointList()
		if !ok {
			return nil, false
		}
		g.pts = pts
	case "POLYGON":
		g.kind = geomPolygon
		rings, ok := p.ringList()
		if !ok {
			return nil, false
		}
		g.rings = rings
	case "MULTIPOINT":
		g.kind = geomMultiPoint
		if !p.eat('(') {
			return nil, false
		}
		form := 0 // 1: MULTIPOINT((1 1), (2 2)); 2: MULTIPOINT(1 1, 2 2)
		for {
			// Either form, the same for every point: MySQL refuses
			// MULTIPOINT((1 2), 3 4).
			wrapped := p.eat('(')
			f := 2
			if wrapped {
				f = 1
			}
			if form != 0 && f != form {
				return nil, false
			}
			form = f
			pt, ok := p.point()
			if !ok || (wrapped && !p.eat(')')) {
				return nil, false
			}
			g.parts = append(g.parts, &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{pt}})
			if p.eat(')') {
				break
			}
			if !p.eat(',') {
				return nil, false
			}
		}
	case "MULTILINESTRING":
		g.kind = geomMultiLineString
		lines, ok := p.ringList()
		if !ok {
			return nil, false
		}
		for _, l := range lines {
			g.parts = append(g.parts, &geometry{kind: geomLineString, srid: srid, pts: l})
		}
	case "MULTIPOLYGON":
		g.kind = geomMultiPolygon
		if !p.eat('(') {
			return nil, false
		}
		for {
			rings, ok := p.ringList()
			if !ok {
				return nil, false
			}
			g.parts = append(g.parts, &geometry{kind: geomPolygon, srid: srid, rings: rings})
			if p.eat(')') {
				break
			}
			if !p.eat(',') {
				return nil, false
			}
		}
	case "GEOMETRYCOLLECTION": // GEOMCOLLECTION names only the type, not WKT
		g.kind = geomGeometryCollection
		if p.word() == "EMPTY" {
			break
		}
		if !p.eat('(') {
			return nil, false
		}
		if p.eat(')') {
			break
		}
		for {
			part, ok := p.geometry(srid, depth+1)
			if !ok {
				return nil, false
			}
			g.parts = append(g.parts, part)
			if p.eat(')') {
				break
			}
			if !p.eat(',') {
				return nil, false
			}
		}
	default:
		return nil, false
	}
	for _, part := range g.parts {
		if !part.valid() {
			return nil, false
		}
	}
	return g, g.valid()
}

// parseWKT reads a WKT text into a geometry of srid, its coordinates in
// the SRS's axis order.
func parseWKT(s string, srid uint32) (*geometry, bool) {
	p := &wktParser{s: s}
	g, ok := p.geometry(srid, 0)
	if !ok {
		return nil, false
	}
	p.skipSpace()
	if p.pos != len(p.s) {
		return nil, false
	}
	return g, true
}

// wktNumber writes a coordinate as MySQL's WKT does: as a double, except
// that a value below 1 whose fixed form would pass 25 characters is written
// with an exponent (my_gcvt's field width for WKT): -1.0718754395722282e-15
// and 1.2345678901234566e-9, but 0.0000000000000012345.
func wktNumber(f float64) string {
	if f == 0 {
		return "0" // -0 too
	}
	text := query.MySQLDoubleText(f)
	if math.Abs(f) < 1 && !strings.Contains(text, "e") {
		e := strconv.FormatFloat(f, 'e', -1, 64) // -1.0718754395722282e-15
		mantissa, exp, _ := strings.Cut(e, "e")
		digits := strings.TrimPrefix(strings.Replace(mantissa, ".", "", 1), "-")
		n, _ := strconv.Atoi(exp)
		width := len(digits) - (n + 1) + 2 // "0." and the zeros before the digits
		if f < 0 {
			width++
		}
		if width > 25 {
			return mantissa + "e" + strconv.Itoa(n)
		}
	}
	return text
}

// wkt writes g (coordinates as held) as MySQL's WKT.
func (g *geometry) wkt() string {
	var sb strings.Builder
	g.writeWKT(&sb, true)
	return sb.String()
}

func writeWKTPoints(sb *strings.Builder, pts [][2]float64) {
	sb.WriteByte('(')
	for i, p := range pts {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(wktNumber(p[0]))
		sb.WriteByte(' ')
		sb.WriteString(wktNumber(p[1]))
	}
	sb.WriteByte(')')
}

func (g *geometry) writeWKT(sb *strings.Builder, named bool) {
	name := geometryTypeName(g.kind)
	if g.kind == geomGeometryCollection {
		name = "GEOMETRYCOLLECTION"
	}
	if named {
		sb.WriteString(name)
	}
	switch g.kind {
	case geomPoint, geomLineString:
		writeWKTPoints(sb, g.pts)
	case geomPolygon:
		sb.WriteByte('(')
		for i, r := range g.rings {
			if i > 0 {
				sb.WriteByte(',')
			}
			writeWKTPoints(sb, r)
		}
		sb.WriteByte(')')
	case geomGeometryCollection:
		if len(g.parts) == 0 {
			sb.WriteString(" EMPTY")
			return
		}
		sb.WriteByte('(')
		for i, part := range g.parts {
			if i > 0 {
				sb.WriteByte(',')
			}
			part.writeWKT(sb, true)
		}
		sb.WriteByte(')')
	default: // MULTI*: members without their names
		sb.WriteByte('(')
		for i, part := range g.parts {
			if i > 0 {
				sb.WriteByte(',')
			}
			part.writeWKT(sb, false)
		}
		sb.WriteByte(')')
	}
}

// --- GeoJSON ---

var geoJSONTypes = map[string]uint32{
	"Point": geomPoint, "LineString": geomLineString, "Polygon": geomPolygon,
	"MultiPoint": geomMultiPoint, "MultiLineString": geomMultiLineString,
	"MultiPolygon": geomMultiPolygon, "GeometryCollection": geomGeometryCollection,
}

// parseGeoJSON reads a GeoJSON geometry, Feature or FeatureCollection
// (longitude first, the internal order).
func parseGeoJSON(text string, srid uint32) (*geometry, bool) {
	var obj map[string]interface{}
	if err := json.Unmarshal([]byte(text), &obj); err != nil {
		return nil, false
	}
	return geoJSONObject(obj, srid, 0)
}

func geoJSONObject(obj map[string]interface{}, srid uint32, depth int) (*geometry, bool) {
	if depth > maxGeometryDepth {
		return nil, false
	}
	typ, _ := obj["type"].(string)
	switch typ {
	case "Feature":
		inner, ok := obj["geometry"].(map[string]interface{})
		if !ok {
			return nil, false
		}
		return geoJSONObject(inner, srid, depth+1)
	case "FeatureCollection":
		features, _ := obj["features"].([]interface{})
		g := &geometry{kind: geomGeometryCollection, srid: srid}
		for _, f := range features {
			fo, ok := f.(map[string]interface{})
			if !ok {
				return nil, false
			}
			part, ok := geoJSONObject(fo, srid, depth+1)
			if !ok {
				return nil, false
			}
			g.parts = append(g.parts, part)
		}
		return g, true
	}
	kind, ok := geoJSONTypes[typ]
	if !ok {
		return nil, false
	}
	g := &geometry{kind: kind, srid: srid}
	if kind == geomGeometryCollection {
		members, _ := obj["geometries"].([]interface{})
		for _, m := range members {
			mo, ok := m.(map[string]interface{})
			if !ok {
				return nil, false
			}
			part, ok := geoJSONObject(mo, srid, depth+1)
			if !ok {
				return nil, false
			}
			g.parts = append(g.parts, part)
		}
		return g, true
	}
	coords := obj["coordinates"]
	point := func(v interface{}) ([2]float64, bool) {
		a, ok := v.([]interface{})
		if !ok || len(a) < 2 {
			return [2]float64{}, false
		}
		x, ok1 := a[0].(float64)
		y, ok2 := a[1].(float64)
		return [2]float64{x, y}, ok1 && ok2
	}
	points := func(v interface{}) ([][2]float64, bool) {
		a, ok := v.([]interface{})
		if !ok {
			return nil, false
		}
		out := make([][2]float64, 0, len(a))
		for _, e := range a {
			p, ok := point(e)
			if !ok {
				return nil, false
			}
			out = append(out, p)
		}
		return out, true
	}
	rings := func(v interface{}) ([][][2]float64, bool) {
		a, ok := v.([]interface{})
		if !ok {
			return nil, false
		}
		var out [][][2]float64
		for _, e := range a {
			r, ok := points(e)
			if !ok {
				return nil, false
			}
			out = append(out, r)
		}
		return out, true
	}
	list, _ := coords.([]interface{})
	switch kind {
	case geomPoint:
		p, ok := point(coords)
		if !ok {
			return nil, false
		}
		g.pts = [][2]float64{p}
	case geomLineString:
		if g.pts, ok = points(coords); !ok {
			return nil, false
		}
	case geomPolygon:
		if g.rings, ok = rings(coords); !ok {
			return nil, false
		}
	case geomMultiPoint:
		pts, ok := points(coords)
		if !ok {
			return nil, false
		}
		for _, p := range pts {
			g.parts = append(g.parts, &geometry{kind: geomPoint, srid: srid, pts: [][2]float64{p}})
		}
	case geomMultiLineString:
		for _, e := range list {
			pts, ok := points(e)
			if !ok {
				return nil, false
			}
			g.parts = append(g.parts, &geometry{kind: geomLineString, srid: srid, pts: pts})
		}
	case geomMultiPolygon:
		for _, e := range list {
			rs, ok := rings(e)
			if !ok {
				return nil, false
			}
			g.parts = append(g.parts, &geometry{kind: geomPolygon, srid: srid, rings: rs})
		}
	}
	for _, part := range g.parts {
		if !part.valid() {
			return nil, false
		}
	}
	return g, g.valid()
}

// geoJSON writes g as MySQL's ST_AsGeoJSON does (longitude first,
// numbers as JSON doubles, rounded to maxDecimals when it is >= 0).
func (g *geometry) geoJSON(maxDecimals int) string {
	var sb strings.Builder
	g.writeGeoJSON(&sb, maxDecimals)
	return sb.String()
}

func geoJSONNumber(f float64, maxDecimals int) string {
	if maxDecimals >= 0 {
		scale := math.Pow(10, float64(maxDecimals))
		f = math.Round(f*scale) / scale
	}
	if f == 0 {
		f = 0 // no -0.0
	}
	return query.MySQLJSONDoubleText(f)
}

func writeGeoJSONPoint(sb *strings.Builder, p [2]float64, maxDecimals int) {
	sb.WriteString("[" + geoJSONNumber(p[0], maxDecimals) + ", " + geoJSONNumber(p[1], maxDecimals) + "]")
}

func writeGeoJSONPoints(sb *strings.Builder, pts [][2]float64, maxDecimals int) {
	sb.WriteByte('[')
	for i, p := range pts {
		if i > 0 {
			sb.WriteString(", ")
		}
		writeGeoJSONPoint(sb, p, maxDecimals)
	}
	sb.WriteByte(']')
}

func writeGeoJSONRings(sb *strings.Builder, rings [][][2]float64, maxDecimals int) {
	sb.WriteByte('[')
	for i, r := range rings {
		if i > 0 {
			sb.WriteString(", ")
		}
		writeGeoJSONPoints(sb, r, maxDecimals)
	}
	sb.WriteByte(']')
}

func (g *geometry) writeGeoJSON(sb *strings.Builder, maxDecimals int) {
	names := map[uint32]string{geomPoint: "Point", geomLineString: "LineString", geomPolygon: "Polygon",
		geomMultiPoint: "MultiPoint", geomMultiLineString: "MultiLineString", geomMultiPolygon: "MultiPolygon",
		geomGeometryCollection: "GeometryCollection"}
	sb.WriteString(`{"type": "` + names[g.kind] + `", `)
	if g.kind == geomGeometryCollection {
		sb.WriteString(`"geometries": [`)
		for i, part := range g.parts {
			if i > 0 {
				sb.WriteString(", ")
			}
			part.writeGeoJSON(sb, maxDecimals)
		}
		sb.WriteString("]}")
		return
	}
	sb.WriteString(`"coordinates": `)
	switch g.kind {
	case geomPoint:
		writeGeoJSONPoint(sb, g.pts[0], maxDecimals)
	case geomLineString:
		writeGeoJSONPoints(sb, g.pts, maxDecimals)
	case geomPolygon:
		writeGeoJSONRings(sb, g.rings, maxDecimals)
	case geomMultiPoint:
		pts := make([][2]float64, len(g.parts))
		for i, part := range g.parts {
			pts[i] = part.pts[0]
		}
		writeGeoJSONPoints(sb, pts, maxDecimals)
	case geomMultiLineString:
		lines := make([][][2]float64, len(g.parts))
		for i, part := range g.parts {
			lines[i] = part.pts
		}
		writeGeoJSONRings(sb, lines, maxDecimals)
	case geomMultiPolygon:
		sb.WriteByte('[')
		for i, part := range g.parts {
			if i > 0 {
				sb.WriteString(", ")
			}
			writeGeoJSONRings(sb, part.rings, maxDecimals)
		}
		sb.WriteByte(']')
	}
	sb.WriteByte('}')
}

// errNotGeometry is MySQL's 1416 for a value a spatial column cannot hold.
var errNotGeometry = errors.New("Cannot get geometry object from data you send to the GEOMETRY field") //nolint:staticcheck // MySQL's message (1416)

// spatialColumnKinds are the WKB kinds a spatial column type stores (0:
// any geometry; GEOMETRYCOLLECTION takes every collection).
var spatialColumnKinds = map[string]uint32{
	"GEOMETRY": 0, "POINT": geomPoint, "LINESTRING": geomLineString, "POLYGON": geomPolygon,
	"MULTIPOINT": geomMultiPoint, "MULTILINESTRING": geomMultiLineString, "MULTIPOLYGON": geomMultiPolygon,
	"GEOMETRYCOLLECTION": geomGeometryCollection, "GEOMCOLLECTION": geomGeometryCollection,
}

// spatialColumnKind reports a spatial column type and the kind it stores.
func spatialColumnKind(sqlType string) (uint32, bool) {
	if sqlType == "" {
		return 0, false
	}
	base := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(base, " ("); i >= 0 {
		base = base[:i]
	}
	kind, ok := spatialColumnKinds[base]
	return kind, ok
}

// checkGeometryColumnValue validates a value written to a spatial column,
// as MySQL does: it must be a geometry (1416) of the column's kind (1416)
// and of its SRID attribute when it has one (3643).
func checkGeometryColumnValue(col *ColumnDef, kind uint32, v interface{}) (interface{}, error) {
	g, ok := parseGeometryValue(v)
	if !ok {
		return nil, errNotGeometry
	}
	switch {
	case kind == 0:
	case kind == geomGeometryCollection:
		if g.kind < geomMultiPoint {
			return nil, errNotGeometry
		}
	case g.kind != kind:
		return nil, errNotGeometry
	}
	if col.SRID != nil && g.srid != *col.SRID {
		return nil, fmt.Errorf("The SRID of the geometry does not match the SRID of the column '%s'. The SRID of the geometry is %d, but the SRID of the column is %d. Consider changing the SRID of the geometry or the SRID property of the column.", col.Name, g.srid, *col.SRID) //nolint:staticcheck // MySQL's message (3643)
	}
	if s, isString := v.(string); isString {
		return s, nil
	}
	return g.encode(), nil
}

// checkSpatialIndexColumns applies MySQL's rules for a SPATIAL index: one
// column (1070), of a spatial type (1687), NOT NULL (1252).
func checkSpatialIndexColumns(table *TableDef, columns []string) error {
	if len(columns) != 1 {
		return errors.New("Too many key parts specified; max 1 parts allowed") //nolint:staticcheck // MySQL's message (1070)
	}
	col := table.Columns[table.GetColumnIndex(columns[0])]
	if _, spatial := spatialColumnKind(col.SQLType); !spatial {
		return errors.New("A SPATIAL index may only contain a geometrical type column") //nolint:staticcheck // MySQL's message (1687)
	}
	if !col.NotNull {
		return errors.New("All parts of a SPATIAL index must be NOT NULL") //nolint:staticcheck // MySQL's message (1252)
	}
	return nil
}
