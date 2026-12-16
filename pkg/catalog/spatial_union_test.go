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

	// Point outside a linestring -> GEOMETRYCOLLECTION
	got = fmt.Sprint(evalOne(`SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,2 0)'), ST_GeomFromText('POINT(5 5)')))`))
	if got != "GEOMETRYCOLLECTION(POINT(5 5),LINESTRING(0 0,2 0))" {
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
