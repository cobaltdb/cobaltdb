package engine

import "testing"

// Geometries, INET6_ATON and ST_AsWKB are binary strings, as in MySQL 8.4.
func TestGeometryResultsAreBinary(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CHARSET(POINT(1, 1)), CHARSET(ST_GeomFromText('POINT(1 1)')), CHARSET(ST_AsWKB(POINT(1, 1))), " +
		"CHARSET(INET6_ATON('1.2.3.4')), CHARSET(ST_SRID(POINT(1, 1), 4326)), LENGTH(INET6_ATON('1.2.3.4'))"
	if got, want := queryRowsText(t, db, ctx, q), "binary,binary,binary,binary,binary,4"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT REGEXP_LIKE(INET6_ATON('1.2.3.4'), 'x')")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if err == nil {
		t.Error("REGEXP_LIKE of a binary string and text: want 3995")
	}
}
