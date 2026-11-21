package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialCollectAggregate pins MySQL 8.4's ST_Collect: non-NULL
// geometries in row order, a MULTI* of one kind else a GEOMETRYCOLLECTION,
// NULL without rows, DISTINCT in first-seen order, grouped, joined and
// windowed forms, and its 3037 / 4034 errors.
func TestSpatialCollectAggregate(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY, g GEOMETRY, k INT)",
		"INSERT INTO p VALUES (1, POINT(1,1), 1), (2, POINT(2,2), 1), (3, ST_GeomFromText('LINESTRING(0 0,1 1)'), 2), (4, NULL, 2), (5, POINT(5,5), 3), (6, ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))'), 3)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT k, ST_AsText(ST_Collect(g)) FROM p GROUP BY k ORDER BY k", "1|MULTIPOINT((1 1),(2 2));2|MULTILINESTRING((0 0,1 1));3|GEOMETRYCOLLECTION(POINT(5 5),POLYGON((0 0,1 0,1 1,0 0)))"},
		{"SELECT ST_AsText(ST_Collect(g)) FROM p", "GEOMETRYCOLLECTION(POINT(1 1),POINT(2 2),LINESTRING(0 0,1 1),POINT(5 5),POLYGON((0 0,1 0,1 1,0 0)))"},
		{"SELECT ST_AsText(ST_Collect(DISTINCT g)) FROM (SELECT POINT(2,2) g UNION ALL SELECT POINT(1,1) UNION ALL SELECT POINT(2,2)) t", "MULTIPOINT((2 2),(1 1))"},
		{"SELECT ST_AsText(ST_Collect(g)) FROM p WHERE id > 100", "NULL"},
		{"SELECT ST_AsText(ST_Collect(g)) FROM (SELECT ST_GeomFromText('MULTIPOINT((1 1),(2 2))') g UNION ALL SELECT POINT(3,3)) t", "GEOMETRYCOLLECTION(MULTIPOINT((1 1),(2 2)),POINT(3 3))"},
		{"SELECT ST_AsText(ST_Collect(g)), ST_SRID(ST_Collect(g)) FROM (SELECT ST_GeomFromText('POINT(1 2)', 4326) g UNION ALL SELECT ST_GeomFromText('POINT(3 4)', 4326)) t", "MULTIPOINT((1 2),(3 4))|4326"},
		{"SELECT k, ST_AsText(ST_Collect(g) OVER (PARTITION BY k ORDER BY id)) FROM p ORDER BY id", "1|MULTIPOINT((1 1));1|MULTIPOINT((1 1),(2 2));2|MULTILINESTRING((0 0,1 1));2|MULTILINESTRING((0 0,1 1));3|MULTIPOINT((5 5));3|GEOMETRYCOLLECTION(POINT(5 5),POLYGON((0 0,1 0,1 1,0 0)))"},
		{"SELECT p.k, ST_AsText(ST_Collect(p.g)) FROM p JOIN p q ON q.id = p.id WHERE p.k < 3 GROUP BY p.k ORDER BY p.k", "1|MULTIPOINT((1 1),(2 2));2|MULTILINESTRING((0 0,1 1))"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT ST_Collect(g) FROM (SELECT ST_GeomFromText('POINT(1 1)', 4326) g UNION ALL SELECT ST_GeomFromText('POINT(2 2)', 0)) t", "contains geometries with different SRIDs: 4326 and 0"},
		{"SELECT ST_Collect(g) FROM (SELECT 'abc' g) t", "Invalid GIS data provided to function st_collect."},
		{"SELECT ST_Collect(k) FROM p GROUP BY k", "Invalid GIS data provided to function st_collect."},
	} {
		if _, err := db.Query(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.q, err, c.want)
		}
	}
}
