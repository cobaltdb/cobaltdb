package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSpatialColumns pins MySQL 8.4's spatial column rules: a spatial
// column takes only geometries of its kind (1416), a SRID attribute
// only geometries of that SRID (3643), SHOW CREATE TABLE writes the SRID
// and SPATIAL KEYs (both were dropped), SHOW INDEX and
// information_schema report them, and a SPATIAL index needs one NOT NULL
// geometry column (1252, 1687). The attributes survive a reopen.
func TestSpatialColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sp.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g4 (id INT PRIMARY KEY, p POINT SRID 4326, g GEOMETRY, l LINESTRING, z POINT SRID 0 NOT NULL, SPATIAL INDEX sz (z))")
	for sql, want := range map[string]string{
		"INSERT INTO g4 (id, l, z) VALUES (1, POINT(1,2), POINT(1,1))":             "Cannot get geometry object from data you send to the GEOMETRY field",
		"INSERT INTO g4 (id, z) VALUES (4, ST_GeomFromText('POINT(41 29)', 4326))": "The SRID of the geometry does not match the SRID of the column 'z'. The SRID of the geometry is 4326, but the SRID of the column is 0.",
		"INSERT INTO g4 (id, g, z) VALUES (5, X'00000000', POINT(1,1))":            "Cannot get geometry object",
		"INSERT INTO g4 (id, g, z) VALUES (6, 'POINT(1 1)', POINT(1,1))":           "Cannot get geometry object",
		"CREATE TABLE g5 (p POINT, SPATIAL INDEX (p))":                             "All parts of a SPATIAL index must be NOT NULL",
		"CREATE TABLE g7 (id INT NOT NULL, SPATIAL INDEX (id))":                    "A SPATIAL index may only contain a geometrical type column",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", sql, err, want)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO g4 (id, g, z) VALUES (2, ST_GeomFromText('LINESTRING(0 0,1 1)', 4326), POINT(1,1))")
	mustExec(t, db, ctx, "INSERT INTO g4 (id, p, z) VALUES (3, ST_GeomFromText('POINT(41 29)', 4326), POINT(1,1))")
	if _, err := db.Exec(ctx, "UPDATE g4 SET p = POINT(1,1) WHERE id = 3"); err == nil || !strings.Contains(err.Error(), "does not match the SRID of the column 'p'") {
		t.Errorf("UPDATE: err = %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	want := "g4|CREATE TABLE `g4` (\n  `id` int NOT NULL,\n  `p` point /*!80003 SRID 4326 */ DEFAULT NULL,\n  `g` geometry DEFAULT NULL,\n  `l` linestring DEFAULT NULL,\n  `z` point NOT NULL /*!80003 SRID 0 */,\n  PRIMARY KEY (`id`),\n  SPATIAL KEY `sz` (`z`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE g4"); got != want {
		t.Errorf("SHOW CREATE TABLE:\n got  %s\n want %s", got, want)
	}
	rows := rowsToStr(t, db, ctx, "SHOW INDEX FROM g4")
	if !strings.Contains(rows, "g4|1|sz|1|z|A|") || !strings.Contains(rows, "|32|NULL||SPATIAL|") {
		t.Errorf("SHOW INDEX = %s", rows)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, SRS_NAME, SRS_ID, GEOMETRY_TYPE_NAME FROM information_schema.ST_GEOMETRY_COLUMNS WHERE TABLE_NAME = 'g4' ORDER BY COLUMN_NAME"); got != "g|NULL|NULL|geometry;l|NULL|NULL|linestring;p|WGS 84|4326|point;z||0|point" {
		t.Errorf("ST_GEOMETRY_COLUMNS = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, SRS_ID FROM information_schema.COLUMNS WHERE TABLE_NAME = 'g4' AND SRS_ID IS NOT NULL ORDER BY COLUMN_NAME"); got != "p|4326;z|0" {
		t.Errorf("COLUMNS.SRS_ID = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, ST_AsText(p), ST_AsText(g) FROM g4 ORDER BY id"); got != "2|NULL|LINESTRING(0 0,1 1);3|POINT(41 29)|NULL" {
		t.Errorf("rows = %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE g6 (id INT, p POINT NOT NULL)")
	mustExec(t, db, ctx, "CREATE SPATIAL INDEX sp6 ON g6 (p)")
	mustExec(t, db, ctx, "ALTER TABLE g6 ADD COLUMN q POINT NOT NULL SRID 4326, ADD SPATIAL INDEX sq (q)")
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE g6"); !strings.Contains(got, "SPATIAL KEY `sp6` (`p`),\n  SPATIAL KEY `sq` (`q`)") {
		t.Errorf("g6 = %s", got)
	}
}
