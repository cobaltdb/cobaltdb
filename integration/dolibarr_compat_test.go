package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Dolibarr's demo dump declares spatial columns (`geopoint point DEFAULT
// NULL`), which were a parse error ("expected data type, got point"), and
// its upgrade scripts repeat schema changes, expecting MySQL's errors for
// the ones already applied. Spatial columns hold binary values (no spatial
// functions) under MySQL's type names; the errors carry MySQL's wording,
// which the protocol maps to its codes (pkg/protocol tests).
func TestSpatialColumnsAndRepeatedSchemaChanges(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE g (id INT PRIMARY KEY, geopoint point DEFAULT NULL, shape GEOMETRY NOT NULL SRID 4326, area POLYGON, gc GEOMETRYCOLLECTION)",
		"INSERT INTO g (id, shape) VALUES (1, 0xE61000000101000000000000000000F03F0000000000000040)",
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_x FOREIGN KEY (pid) REFERENCES p (id))",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'g' ORDER BY ORDINAL_POSITION"), "id|int;geopoint|point;shape|geometry;area|polygon;gc|geomcollection"; got != want {
		t.Errorf("spatial types: got %s, want %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT HEX(shape), geopoint FROM g"); got != "E61000000101000000000000000000F03F0000000000000040|NULL" {
		t.Errorf("spatial value: %s", got)
	}
	for _, tc := range []struct{ stmt, want string }{
		{"ALTER TABLE c ADD CONSTRAINT fk_x FOREIGN KEY (pid) REFERENCES p (id)", "Duplicate foreign key constraint name 'fk_x'"},
		{"ALTER TABLE c DROP FOREIGN KEY nope_fk", "Can't DROP 'nope_fk'; check that column/key exists"},
		{"ALTER TABLE c DROP COLUMN nope", "Can't DROP 'nope'; check that column/key exists"},
		{"ALTER TABLE c MODIFY COLUMN nope varchar(10)", "column nope not found in table c"},
		{"ALTER TABLE c ADD COLUMN pid INT", "column pid already exists in table c"},
	} {
		_, err := db.Exec(ctx, tc.stmt)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want %q", tc.stmt, err, tc.want)
		}
	}
}
