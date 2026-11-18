package integration

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialFunctions pins MySQL 8.4's spatial functions (they were
// unknown): constructors, WKT/WKB/GeoJSON conversions with the internal
// SRID + WKB format and a geographic SRS's latitude-first axis order,
// measurements (Andoyer geodesic distance for SRID 4326, ST_Distance_Sphere)
// and relations. Expected values are MySQL's.
func TestSpatialFunctions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	checks := []struct{ sql, want string }{
		{"SELECT HEX(POINT(1, 2)), HEX(ST_GeomFromText('POINT(41 29)', 4326)), HEX(ST_AsBinary(ST_GeomFromText('POINT(41 29)', 4326)))",
			"000000000101000000000000000000F03F0000000000000040|E610000001010000000000000000003D400000000000804440|010100000000000000008044400000000000003D40"},
		{"SELECT ST_X(ST_GeomFromText('POINT(41 29)', 4326)), ST_Y(ST_GeomFromText('POINT(41 29)', 4326)), ST_Longitude(ST_GeomFromText('POINT(41 29)', 4326))", "41|29|29"},
		{"SELECT ST_AsText(ST_GeomFromText('LINESTRING(0 0, 1.5 1,2 2.25)')), ST_AsText(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,3 2,3 3,2 2))')), ST_AsText(ST_GeomFromText('MULTIPOINT(1 1, 2 2)'))",
			"LINESTRING(0 0,1.5 1,2 2.25)|POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,3 2,3 3,2 2))|MULTIPOINT((1 1),(2 2))"},
		{"SELECT ST_AsText(ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,1 1))')), ST_AsText(ST_GeomFromText('POINT(0.1 1e20)')), ST_AsText(ST_GeomFromText('GEOMETRYCOLLECTION EMPTY'))",
			"GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,1 1))|POINT(0.1 1e20)|GEOMETRYCOLLECTION EMPTY"},
		{"SELECT ST_AsGeoJSON(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')), ST_AsGeoJSON(ST_GeomFromText('POINT(41 29)', 4326)), ST_AsGeoJSON(POINT(0.333333, 2), 2)",
			`{"type": "Polygon", "coordinates": [[[0.0, 0.0], [10.0, 0.0], [10.0, 10.0], [0.0, 10.0], [0.0, 0.0]]]}|{"type": "Point", "coordinates": [29.0, 41.0]}|{"type": "Point", "coordinates": [0.33, 2.0]}`},
		{`SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[29,41]}')), ST_SRID(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[29,41]}'))`, "POINT(41 29)|4326"},
		{"SELECT ROUND(ST_Distance(ST_GeomFromText('POINT(41 29)', 4326), ST_GeomFromText('POINT(39.93 32.85)', 4326)), 6)", "347432.612003"},
		{"SELECT ROUND(ST_Distance_Sphere(POINT(28.97, 41.01), POINT(32.85, 39.93)), 6), ROUND(ST_Distance_Sphere(ST_GeomFromText('POINT(41.01 28.97)', 4326), ST_GeomFromText('POINT(39.93 32.85)', 4326)), 6)",
			"349453.487895|349454.736925"},
		{"SELECT ST_Distance(POINT(0,0), ST_GeomFromText('LINESTRING(1 1, 2 0)')), ST_Distance(POINT(5,5), ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')), ST_Length(ST_GeomFromText('LINESTRING(0 0,3 4)')), ST_Area(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,3 2,3 3,2 2))'))",
			"1.4142135623730951|0|5|99.5"},
		{"SELECT ST_Contains(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), POINT(10,5)), ST_Intersects(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), POINT(10,5)), MBRContains(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), POINT(10,5)), ST_Within(POINT(2.5,2.4), ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,3 2,3 3,2 2))'))",
			"0|1|0|0"},
		{"SELECT ST_GeometryType(POINT(1,1)), ST_IsEmpty(POINT(1,1)), ST_NumPoints(ST_GeomFromText('LINESTRING(0 0,3 4)')), ST_AsText(ST_Envelope(ST_GeomFromText('LINESTRING(0 0,3 4)'))), ST_AsText(ST_Centroid(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')))",
			"POINT|0|2|POLYGON((0 0,3 0,3 4,0 4,0 0))|POINT(5 5)"},
		{"SELECT ST_AsText(ST_SRID(POINT(1,2), 4326)), ST_SRID(ST_SRID(POINT(1,2), 4326)), ST_AsText(ST_X(POINT(1,2), 9)), ST_AsText(ST_MakeEnvelope(POINT(0,0), POINT(2,3)))",
			"POINT(2 1)|4326|POINT(9 2)|POLYGON((0 0,2 0,2 3,0 3,0 0))"},
		{"SELECT ST_GeoHash(POINT(28.97, 41.01), 10), ST_AsText(ST_PointFromGeoHash('sxk9', 0)), ST_LatFromGeoHash('sxk9'), ST_LongFromGeoHash('sxk9')", "sxk971xk9f|POINT(29 41)|41|29"},
		{"SELECT ST_AsText(NULL), ST_X(NULL), ST_GeomFromText(NULL)", "NULL|NULL|NULL"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
	for sql, want := range map[string]string{
		"SELECT ST_Contains(POINT(1,1), ST_GeomFromText('POINT(1 1)', 4326))": "given two geometries of different srids: 0 and 4326",
		"SELECT ST_GeomFromText('POINT(1)')":                                  "Invalid GIS data provided to function st_geomfromtext.",
		"SELECT ST_GeomFromText('POLYGON((0 0,1 0,1 1))')":                    "Invalid GIS data",
		"SELECT ST_GeomFromText('POINT(1 2)', 9999)":                          "There's no spatial reference system with SRID 9999.",
		"SELECT ST_GeomFromText('POINT(100 29)', 4326)":                       "Latitude 100.000000 is out of range in function st_geomfromtext.",
		"SELECT ST_Latitude(POINT(1,2))":                                      "only defined for geographic spatial reference systems",
		"SELECT ST_PointFromText('LINESTRING(0 0,1 1)')":                      "WKT value is a geometry of unexpected type LINESTRING in st_pointfromtext.",
		"SELECT ST_AsText('abc')":                                             "Invalid GIS data provided to function st_astext.",
	} {
		if _, err := db.Query(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", sql, err, want)
		}
	}
	// Geometry columns: stored as written, queried by distance and
	// containment.
	mustExec(t, db, ctx, "CREATE TABLE shops (id INT PRIMARY KEY, loc POINT NOT NULL, area POLYGON)")
	mustExec(t, db, ctx, "INSERT INTO shops VALUES (1, POINT(29.03, 40.99), NULL), (2, POINT(29.00, 41.04), ST_GeomFromText('POLYGON((28.9 41,29.1 41,29.1 41.1,28.9 41.1,28.9 41))')), (3, ST_GeomFromText('POINT(32.85 39.93)'), NULL)")
	if got := rowsToStr(t, db, ctx, "SELECT id, ROUND(ST_Distance_Sphere(loc, POINT(29.0, 41.0))) AS m FROM shops ORDER BY m"); got != "1|2752;2|4448;3|346712" {
		t.Errorf("distances = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT a.id, b.id FROM shops a JOIN shops b ON ST_Contains(b.area, a.loc) ORDER BY a.id"); got != "2|2" {
		t.Errorf("containment join = %s", got)
	}
	rows, err := db.Query(ctx, "SELECT loc FROM shops WHERE id = 3")
	if err != nil {
		t.Fatal(err)
	}
	var raw []byte
	for rows.Next() {
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	if got := strings.ToUpper(hex.EncodeToString(raw)); got != "000000000101000000CDCCCCCCCC6C4040D7A3703D0AF74340" {
		t.Errorf("stored POINT = %s", got)
	}
}
