package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A COM_STMT_PREPARE probe reads no rows, so result columns get only
// their declared types; clients that type results from the prepare
// response (Prisma) read untyped columns as strings. These shapes were
// VARCHAR there while MySQL 8.4 declares the types below.
func TestPrepareResultTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE pr (id INT PRIMARY KEY, g INT, u INT UNSIGNED, s VARCHAR(10), f DOUBLE, d DECIMAL(8,2), b TINYINT, dt DATETIME)",
		"CREATE VIEW pv_union AS SELECT g FROM pr UNION SELECT d FROM pr",
		"CREATE VIEW pv_limit AS SELECT id, g FROM pr ORDER BY g DESC LIMIT 3",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT BIT_OR(g) FROM pr", "BIGINT UNSIGNED"},
		{"SELECT BIT_AND(s) FROM pr GROUP BY g", "BIGINT UNSIGNED"},
		{"SELECT BIT_XOR(f) FROM pr", "BIGINT UNSIGNED"},
		{"SELECT MIN(DISTINCT g) FROM pr", "INT"},
		{"SELECT MAX(DISTINCT dt) FROM pr", "DATETIME"},
		{"SELECT MAX(g + 0) FROM pr", "BIGINT"},
		{"SELECT MIN(ROUND(f, 1)) FROM pr", "DOUBLE"},
		{"SELECT SUM(s) FROM pr", "DOUBLE"},
		{"SELECT AVG(DISTINCT IF(g > 1, d, f)) FROM pr", "DOUBLE"},
		{"SELECT SUM(DISTINCT d) FROM pr", "DECIMAL(30,2)"},
		{"SELECT 1e3", "DOUBLE"},
		{"SELECT FALSE FROM pr", "BIGINT(1)"}, // LONGLONG of length 1
		{"SELECT EXP(g), ATAN2(g, 1) + 1 FROM pr", "DOUBLE,DOUBLE"},
		{"SELECT NOW(), NOW(3), CURDATE(), CURTIME() FROM pr", "DATETIME,DATETIME(3),DATE,TIME"},
		{"SELECT UNIX_TIMESTAMP(), UNIX_TIMESTAMP(dt) FROM pr", "BIGINT,BIGINT"},
		{"SELECT g & 4, ~g, g << 2 FROM pr", "BIGINT UNSIGNED,BIGINT UNSIGNED,BIGINT UNSIGNED"},
		{"SELECT IF(g > 0, SIN(g), 'x') FROM pr", ""}, // a string branch: not DOUBLE
		// Views over set operations and LIMITed views (COUNT(*) over
		// them was VARCHAR: the view had no typed source).
		{"SELECT COUNT(*) FROM pv_union", "BIGINT"},
		{"SELECT * FROM pv_union", "DECIMAL(12,2)"},
		{"SELECT COUNT(*) FROM pv_limit", "BIGINT"},
	} {
		rows, err := db.PrepareColumns(ctx, c.sql, 0)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		got := ""
		for i, h := range rows.ColumnTypeHints() {
			if i > 0 {
				got += ","
			}
			got += h
		}
		if got != c.want {
			t.Errorf("%s: prepare hints %q, want %q", c.sql, got, c.want)
		}
	}
}
