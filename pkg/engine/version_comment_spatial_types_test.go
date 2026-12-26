package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A version comment with no space after its version is named and warned
// about as MySQL 8.4 does: 1 /*!80000+1*/ is column "1 +1" with one 4164
// warning per such comment, also from the statement cache.
func TestVersionCommentWarningsInSession(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	ctx := WithSession(context.Background(), sess)
	for round := 0; round < 2; round++ { // the second parse comes from the cache
		rows, err := db.Query(ctx, "SELECT 1 /*!80000+1*/, 2 /*!90000+2*/, 3 /*!80000 +3*/")
		if err != nil {
			t.Fatal(err)
		}
		cols := rows.Columns()
		var a, b, c int64
		if !rows.Next() {
			t.Fatal("no row")
		}
		if err := rows.Scan(&a, &b, &c); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if strings.Join(cols, "|") != "1 +1|2|3  +3" || a != 2 || b != 2 || c != 6 {
			t.Fatalf("round %d: columns %q, values %d %d %d", round, cols, a, b, c)
		}
		diag := sess.Diagnostics()
		if len(diag) != 2 || sess.WarningCount() != 2 {
			t.Fatalf("round %d: diagnostics %v (count %d), want two 4164 warnings", round, diag, sess.WarningCount())
		}
		for _, d := range diag {
			if d.Level != "Warning" || d.Message != query.VersionCommentNoSpace.Error() {
				t.Fatalf("round %d: diagnostic %+v", round, d)
			}
		}
	}
	if _, err := db.Exec(ctx, "CREATE TABLE vc (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if len(sess.Diagnostics()) != 0 {
		t.Fatalf("a clean statement kept %v", sess.Diagnostics())
	}
	if _, err := db.Exec(ctx, "INSERT INTO vc VALUES (1) /*!80000,(2)*/"); err != nil {
		t.Fatal(err)
	}
	if d := sess.Diagnostics(); len(d) != 1 || d[0].Message != query.VersionCommentNoSpace.Error() {
		t.Fatalf("INSERT diagnostics %v", d)
	}
}

// Spatial functions have MySQL 8.4's result types: text results are
// LONGTEXT/VARCHAR, overlays and the setter forms GEOMETRY (CREATE TABLE
// ... AS SELECT of ST_Union failed: its column was text), predicates and
// counts int.
func TestSpatialFunctionResultTypes(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	g, h := "ST_GeomFromText('LINESTRING(0 0,1 0)')", "ST_GeomFromText('LINESTRING(1 0,2 0)')"
	p, poly := "ST_GeomFromText('POINT(1 2)')", "ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))')"
	items := []struct{ expr, ctas, hint string }{
		{"ST_AsText(" + g + ")", "longtext", "LONGTEXT"},
		{"ST_AsWKT(" + g + ")", "longtext", "LONGTEXT"},
		{"ST_GeoHash(1, 2, 10)", "varchar(100)", "VARCHAR(100)"},
		{"ST_GeometryType(" + g + ")", "varchar(15)", "VARCHAR(15)"},
		{"ST_Union(" + g + ", " + h + ")", "geometry", "GEOMETRY"},
		{"ST_Intersection(" + g + ", " + h + ")", "geometry", "GEOMETRY"},
		{"ST_Difference(" + g + ", " + h + ")", "geometry", "GEOMETRY"},
		{"ST_SymDifference(" + g + ", " + h + ")", "geometry", "GEOMETRY"},
		{"ST_SRID(" + p + ", 4326)", "geometry", "GEOMETRY"},
		{"ST_X(" + p + ", 5)", "geometry", "GEOMETRY"},
		{"ST_SRID(" + g + ")", "int", "BIGINT"},
		{"ST_NumPoints(" + g + ")", "int", "BIGINT"},
		{"ST_Contains(" + poly + ", " + p + ")", "int", "BIGINT"},
		{"MBRWithin(" + p + ", " + poly + ")", "int", "BIGINT"},
		{"ST_X(" + p + ")", "double", "DOUBLE"},
	}
	var sel []string
	for i, it := range items {
		sel = append(sel, it.expr+" AS c"+string(rune('a'+i)))
	}
	q := "SELECT " + strings.Join(sel, ", ")
	if _, err := db.Exec(ctx, "CREATE TABLE sp AS "+q); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SHOW CREATE TABLE sp")
	if err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if !rows.Next() {
		t.Fatal("no SHOW CREATE row")
	}
	if err := rows.Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	rows, err = db.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	rows.Close()
	for i, it := range items {
		col := "`c" + string(rune('a'+i)) + "` " + it.ctas
		if !strings.Contains(ddl, col+" ") && !strings.Contains(ddl, col+",") {
			t.Errorf("%s: CTAS column not %q in\n%s", it.expr, col, ddl)
		}
		if i < len(hints) && hints[i] != it.hint {
			t.Errorf("%s: result type %q, want %q", it.expr, hints[i], it.hint)
		}
	}
}
