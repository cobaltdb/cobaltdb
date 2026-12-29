package engine

import (
	"context"
	"strings"
	"testing"
)

// Distance functions take any unit of ST_UNITS_OF_MEASURE (multiplying by
// one over its length, as MySQL does), a NULL unit gives NULL, and
// ST_FrechetDistance/ST_HausdorffDistance work in geographic SRSs with
// Andoyer's distance, the digits MySQL 8.4 returns.
func TestSpatialUnitsAndGeographicDiscreteDistances(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	const p0, p1 = "ST_GeomFromText('POINT(0 0)', 4326)", "ST_GeomFromText('POINT(3 4)', 4326)"
	const l1, l2 = "ST_GeomFromText('LINESTRING(0 0,0 5,5 5)', 4326)", "ST_GeomFromText('LINESTRING(0 1,0 6,3 3,5 6)', 4326)"
	check("SELECT ST_Distance("+p0+", "+p1+"), ST_Distance("+p0+", "+p1+", 'foot'), ST_Distance("+p0+", "+p1+", 'Clarke''s foot'), ST_Distance("+p0+", "+p1+", NULL) IS NULL",
		"555093.4785976429,1.82117283004476e+06,1.8211891693620253e+06,true")
	check("SELECT ST_Distance(ST_GeomFromText('POINT(0 0)', 3857), ST_GeomFromText('POINT(3 4)', 3857), 'foot')", "16.404199475065614")
	check("SELECT ST_FrechetDistance("+l1+", "+l2+"), ST_FrechetDistance("+l1+", "+l2+", 'foot')",
		"313421.1999416798,1.0282847767115477e+06")
	check("SELECT ST_HausdorffDistance("+l1+", "+l2+"), ST_HausdorffDistance(ST_GeomFromText('MULTIPOINT(0 0,0 5,5 5)', 4326), ST_GeomFromText('POINT(0 1)', 4326), 'foot')",
		"111319.49079326246,365221.4264870815")
	check("SELECT ST_Distance(ST_GeomFromText('POINT(10 20)', 4326), ST_GeomFromText('POINT(-30 100)', 4326)), ST_Length(ST_GeomFromText('LINESTRING(0 0,10 10,20 25,-5 170)', 4326))",
		"9.616845627389185e+06,1.9413008065819968e+07")
	check("SELECT COUNT(*), SUM(CONVERSION_FACTOR) FROM information_schema.ST_UNITS_OF_MEASURE", "47,6230.16772365129")
	for q, want := range map[string]string{
		"SELECT ST_Distance(" + p0 + ", " + p1 + ", 'parsec')":                                                               "no unit of measure named 'parsec'",
		"SELECT ST_FrechetDistance(ST_GeomFromText('LINESTRING(0 0,1 1)'), ST_GeomFromText('LINESTRING(0 1,1 2)'), 'metre')": "SRID 0, which doesn't specify a length unit",
	} {
		if _, err := db.Query(context.Background(), q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", q, err, want)
		}
	}
}
