package catalog

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestSTUnionCartesian(t *testing.T) {
	c := newPartitionTestCatalog(t)

	evalOne := func(sql string) interface{} {
		t.Helper()
		stmt, err := query.Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		_, rows, err := c.Select(stmt.(*query.SelectStmt), nil)
		if err != nil {
			t.Fatalf("Select(%q): %v", sql, err)
		}
		if len(rows) != 1 || len(rows[0]) != 1 {
			t.Fatalf("Select(%q) rows = %v", sql, rows)
		}
		return rows[0][0]
	}

	evalErr := func(sql string) {
		t.Helper()
		stmt, err := query.Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		if _, _, err := c.Select(stmt.(*query.SelectStmt), nil); err == nil {
			t.Fatalf("expected error for %q, got nil", sql)
		}
	}

	// Roadmap #28 exact case: two adjacent Cartesian linestrings -> MULTILINESTRING
	got := fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,1 0)'), ST_GeomFromText('LINESTRING(1 0,2 0)')))`))
	if got != "MULTILINESTRING((0 0,1 0),(1 0,2 0))" {
		t.Fatalf("adjacent linestrings ST_Union = %q, want MULTILINESTRING((0 0,1 0),(1 0,2 0))", got)
	}

	// Identical / reversed linestrings collapse to a single LINESTRING
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,1 0)'), ST_GeomFromText('LINESTRING(1 0,0 0)')))`))
	if got != "LINESTRING(0 0,1 0)" {
		t.Fatalf("duplicate reversed linestring ST_Union = %q, want LINESTRING(0 0,1 0)", got)
	}

	// Distinct points -> MULTIPOINT; identical points -> POINT
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('POINT(1 2)'), ST_GeomFromText('POINT(3 4)')))`))
	if got != "MULTIPOINT((1 2),(3 4))" {
		t.Fatalf("two points ST_Union = %q, want MULTIPOINT((1 2),(3 4))", got)
	}
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('POINT(1 2)'), ST_GeomFromText('POINT(1 2)')))`))
	if got != "POINT(1 2)" {
		t.Fatalf("same point ST_Union = %q, want POINT(1 2)", got)
	}

	// Point on a linestring is absorbed by the linestring
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,2 0)'), ST_GeomFromText('POINT(1 0)')))`))
	if got != "LINESTRING(0 0,2 0)" {
		t.Fatalf("point on line ST_Union = %q, want LINESTRING(0 0,2 0)", got)
	}

	// Point outside a linestring -> GEOMETRYCOLLECTION, lines before points as in MySQL
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,2 0)'), ST_GeomFromText('POINT(5 5)')))`))
	if got != "GEOMETRYCOLLECTION(LINESTRING(0 0,2 0),POINT(5 5))" {
		t.Fatalf("mixed point+line ST_Union = %q", got)
	}

	// Inner polygon absorbed by outer polygon
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), ST_GeomFromText('POLYGON((2 2,4 2,4 4,2 4,2 2))')))`))
	if got != "POLYGON((0 0,10 0,10 10,0 10,0 0))" {
		t.Fatalf("nested polygon ST_Union = %q", got)
	}

	// NULL propagation
	if v := evalOne(`SELECT ST_Union(ST_GeomFromText('POINT(1 2)'), NULL)`); v != nil {
		t.Fatalf("NULL ST_Union = %v, want nil", v)
	}

	// SRID mismatch and geographic SRID rejection
	evalErr(`SELECT ST_Union(ST_GeomFromText('POINT(1 2)', 0), ST_GeomFromText('POINT(1 2)', 3857))`)
	evalErr(`SELECT ST_Union(ST_GeomFromText('POINT(1 2)', 4326), ST_GeomFromText('POINT(3 4)', 4326))`)
}

func TestSTIntersectionDifferenceSymDifference(t *testing.T) {
	c := newPartitionTestCatalog(t)

	evalOne := func(sql string) interface{} {
		t.Helper()
		stmt, err := query.Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		_, rows, err := c.Select(stmt.(*query.SelectStmt), nil)
		if err != nil {
			t.Fatalf("Select(%q): %v", sql, err)
		}
		if len(rows) != 1 || len(rows[0]) != 1 {
			t.Fatalf("Select(%q) rows = %v", sql, rows)
		}
		return rows[0][0]
	}

	// 1. Crossing lines -> POINT(1 1)
	got := fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Intersection(ST_GeomFromText('LINESTRING(0 0,2 2)'), ST_GeomFromText('LINESTRING(0 2,2 0)')))`))
	if got != "POINT(1 1)" {
		t.Fatalf("crossing lines ST_Intersection = %q, want POINT(1 1)", got)
	}

	// 2. Collinear overlapping lines -> LINESTRING(1 0,2 0)
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Intersection(ST_GeomFromText('LINESTRING(0 0,2 0)'), ST_GeomFromText('LINESTRING(1 0,3 0)')))`))
	if got != "LINESTRING(1 0,2 0)" {
		t.Fatalf("overlapping lines ST_Intersection = %q, want LINESTRING(1 0,2 0)", got)
	}

	// 3. Line clipped by Polygon -> LINESTRING(0 1,2 1)
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Intersection(ST_GeomFromText('LINESTRING(-1 1,3 1)'), ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))')))`))
	if got != "LINESTRING(0 1,2 1)" {
		t.Fatalf("line-polygon ST_Intersection = %q, want LINESTRING(0 1,2 1)", got)
	}

	// 4. Overlapping squares [0,2]x[0,2] ∩ [1,3]x[1,3] -> square [1,2]x[1,2] with area 1
	area := evalOne(`SELECT ST_Area(ST_Intersection(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'), ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))')))`)
	if af, ok := area.(float64); !ok || af < 0.999999 || af > 1.000001 {
		t.Fatalf("overlapping squares ST_Area(ST_Intersection) = %v, want 1.0", area)
	}

	// 5. Disjoint geometries -> GEOMETRYCOLLECTION EMPTY
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Intersection(ST_GeomFromText('POINT(0 0)'), ST_GeomFromText('POINT(5 5)')))`))
	if got != "GEOMETRYCOLLECTION EMPTY" {
		t.Fatalf("disjoint ST_Intersection = %q, want GEOMETRYCOLLECTION EMPTY", got)
	}

	// 6. Line difference: [0,3] - [1,2] -> MULTILINESTRING((0 0,1 0),(2 0,3 0))
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Difference(ST_GeomFromText('LINESTRING(0 0,3 0)'), ST_GeomFromText('LINESTRING(1 0,2 0)')))`))
	if got != "MULTILINESTRING((0 0,1 0),(2 0,3 0))" {
		t.Fatalf("line ST_Difference = %q, want MULTILINESTRING((0 0,1 0),(2 0,3 0))", got)
	}

	// 7. Polygon minus strictly interior polygon -> polygon with hole (area 100 - 4 = 96)
	holeArea := evalOne(`SELECT ST_Area(ST_Difference(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), ST_GeomFromText('POLYGON((2 2,4 2,4 4,2 4,2 2))')))`)
	if af, ok := holeArea.(float64); !ok || af < 95.999 || af > 96.001 {
		t.Fatalf("polygon hole ST_Difference area = %v, want 96.0", holeArea)
	}

	// 8. Symmetric difference of overlapping lines [0,2] Δ [1,3] -> MULTILINESTRING((0 0,1 0),(2 0,3 0))
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_SymDifference(ST_GeomFromText('LINESTRING(0 0,2 0)'), ST_GeomFromText('LINESTRING(1 0,3 0)')))`))
	if got != "MULTILINESTRING((0 0,1 0),(2 0,3 0))" {
		t.Fatalf("line ST_SymDifference = %q, want MULTILINESTRING((0 0,1 0),(2 0,3 0))", got)
	}

	// 9. NULL propagation
	if v := evalOne(`SELECT ST_Intersection(NULL, ST_GeomFromText('POINT(1 1)'))`); v != nil {
		t.Fatalf("NULL ST_Intersection = %v, want nil", v)
	}
	if v := evalOne(`SELECT ST_Difference(ST_GeomFromText('POINT(1 1)'), NULL)`); v != nil {
		t.Fatalf("NULL ST_Difference = %v, want nil", v)
	}
	if v := evalOne(`SELECT ST_SymDifference(NULL, ST_GeomFromText('POINT(1 1)'))`); v != nil {
		t.Fatalf("NULL ST_SymDifference = %v, want nil", v)
	}
}
