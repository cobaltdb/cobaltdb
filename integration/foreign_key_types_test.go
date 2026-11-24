package integration

import (
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// The two sides of a foreign key must have types InnoDB can compare
// (MySQL 8.4's 3780, also with FOREIGN_KEY_CHECKS=0): integers of one
// size and sign, strings of one collation, one temporal kind.
func TestForeignKeyColumnTypesMustMatch(t *testing.T) {
	db, ctx := p2db(t)
	ctx = engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE fp (id INT PRIMARY KEY, code VARCHAR(10) COLLATE utf8mb4_0900_ai_ci UNIQUE, ui INT UNSIGNED UNIQUE, d DATE UNIQUE, t DATETIME(3) UNIQUE, f DOUBLE UNIQUE, e ENUM('a','b') UNIQUE, dec1 DECIMAL(5,2) UNIQUE)")
	refused := []struct{ sql, want string }{
		{"CREATE TABLE c1 (x BIGINT, FOREIGN KEY (x) REFERENCES fp(id))", "Referencing column 'x' and referenced column 'id' in foreign key constraint 'c1_ibfk_1' are incompatible."},
		{"CREATE TABLE c2 (x INT UNSIGNED, FOREIGN KEY (x) REFERENCES fp(id))", "'c2_ibfk_1' are incompatible"},
		{"CREATE TABLE c3 (x SMALLINT, CONSTRAINT named FOREIGN KEY (x) REFERENCES fp(id))", "in foreign key constraint 'named' are incompatible"},
		{"CREATE TABLE c4 (x VARCHAR(10) COLLATE utf8mb4_bin, FOREIGN KEY (x) REFERENCES fp(code))", "'c4_ibfk_1' are incompatible"},
		{"CREATE TABLE c5 (x DATETIME, FOREIGN KEY (x) REFERENCES fp(d))", "'c5_ibfk_1' are incompatible"},
		{"CREATE TABLE c6 (x FLOAT, FOREIGN KEY (x) REFERENCES fp(f))", "'c6_ibfk_1' are incompatible"},
		{"CREATE TABLE c7 (x VARCHAR(5), FOREIGN KEY (x) REFERENCES fp(e))", "'c7_ibfk_1' are incompatible"},
		{"CREATE TABLE c8 (x BIGINT UNSIGNED, FOREIGN KEY (x) REFERENCES fp(ui))", "'c8_ibfk_1' are incompatible"},
		{"CREATE TABLE c9 (id INT PRIMARY KEY, par BIGINT, FOREIGN KEY (par) REFERENCES c9(id))", "'c9_ibfk_1' are incompatible"},
	}
	for _, c := range refused {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: got %v, want %q", c.sql, err, c.want)
		}
	}
	for _, sql := range []string{
		"CREATE TABLE k1 (x INTEGER, FOREIGN KEY (x) REFERENCES fp(id))",
		"CREATE TABLE k2 (x CHAR(3) COLLATE utf8mb4_0900_ai_ci, FOREIGN KEY (x) REFERENCES fp(code))",
		"CREATE TABLE k3 (x TIMESTAMP(6) NULL, FOREIGN KEY (x) REFERENCES fp(t))",
		"CREATE TABLE k4 (x REAL, FOREIGN KEY (x) REFERENCES fp(f))",
		"CREATE TABLE k5 (x ENUM('a','c'), FOREIGN KEY (x) REFERENCES fp(e))",
		"CREATE TABLE k6 (x DECIMAL(7,3), FOREIGN KEY (x) REFERENCES fp(dec1))",
		"CREATE TABLE k7 (x INT UNSIGNED ZEROFILL, FOREIGN KEY (x) REFERENCES fp(ui))",
		"CREATE TABLE k8 (x INT)",
	} {
		mustExec(t, db, ctx, sql)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE k8 ADD CONSTRAINT fz FOREIGN KEY (x) REFERENCES fp(code)"); err == nil || !strings.Contains(err.Error(), "referenced column 'code' in foreign key constraint 'fz' are incompatible") {
		t.Fatalf("ADD FOREIGN KEY: %v", err)
	}
	// MODIFY of either side.
	if _, err := db.Exec(ctx, "ALTER TABLE k1 MODIFY x BIGINT"); err == nil || !strings.Contains(err.Error(), "'k1_ibfk_1' are incompatible") {
		t.Fatalf("MODIFY child: %v", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE k1 MODIFY x INT NOT NULL")
	if _, err := db.Exec(ctx, "ALTER TABLE fp MODIFY id BIGINT"); err == nil || !strings.Contains(err.Error(), "'k1_ibfk_1' are incompatible") {
		t.Fatalf("MODIFY parent: %v", err)
	}
	// With FOREIGN_KEY_CHECKS=0 a missing parent is accepted, and the
	// parent created later must match.
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 0")
	mustExec(t, db, ctx, "CREATE TABLE late (x INT, FOREIGN KEY (x) REFERENCES later(id))")
	if _, err := db.Exec(ctx, "CREATE TABLE later (id BIGINT PRIMARY KEY)"); err == nil || !strings.Contains(err.Error(), "'late_ibfk_1' are incompatible") {
		t.Fatalf("parent created later: %v", err)
	}
	mustExec(t, db, ctx, "CREATE TABLE later (id INT PRIMARY KEY)")
}
