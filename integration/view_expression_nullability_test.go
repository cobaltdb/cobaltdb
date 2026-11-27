package integration

import (
	"context"
	"strings"
	"testing"
)

// TestViewExpressionColumnNullability pins MySQL 8.4: a view column
// computed by an expression that cannot be NULL (arithmetic and IFNULL of
// NOT NULL columns, literals, NOW(), CURDATE()) is NOT NULL in
// information_schema.COLUMNS with its type's zero value as the default;
// others stay nullable without one. Every expression column was nullable.
func TestViewExpressionColumnNullability(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE nn (id INT PRIMARY KEY, f FLOAT NOT NULL, db DOUBLE NOT NULL, v VARCHAR(5) NOT NULL, dc DECIMAL(7,3) NOT NULL)")
	mustExec(t, db, ctx, "CREATE VIEW vc2 AS SELECT f * 2 AS f1, db / 2 AS db1, IFNULL(v, 'x') AS v1, dc * 2 AS dc1, dc / 3 AS dc2, ROUND(dc, 1) AS dc3, CAST(id AS CHAR) AS cc, 1.5 AS lit, CURDATE() AS cd, NOW(3) AS n3 FROM nn")
	got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, IFNULL(COLUMN_DEFAULT, 'NULL'), IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'vc2' ORDER BY ORDINAL_POSITION")
	want := strings.Join([]string{"f1|0|NO", "db1|NULL|YES", "v1||NO", "dc1|0.000|NO", "dc2|NULL|YES", "dc3|0.0|NO",
		"cc|NULL|YES", "lit|0.0|NO", "cd|0000-00-00|NO", "n3|0000-00-00 00:00:00.000|NO"}, ";")
	if got != want {
		t.Errorf("view columns = %s, want %s", got, want)
	}
}

// TestCreateTableAsSelectNiladicFunctions pins MySQL 8.4's CREATE TABLE
// ... AS SELECT of NOW(), CURDATE(), CURTIME(), UNIX_TIMESTAMP(), RAND()
// (NOT NULL; a TIME defaults to '00:00:00', a DATE/DATETIME to nothing)
// and UUID() (varchar(36)). They were nullable, and UUID() a TEXT.
func TestCreateTableAsSelectNiladicFunctions(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ct1 AS SELECT NOW() a, CURDATE() b, CURTIME() c, UTC_TIMESTAMP() d, NOW(3) e, SYSDATE() f, UNIX_TIMESTAMP() g, RAND() l, UUID() m")
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE ct1")
	for _, want := range []string{
		"`a` datetime NOT NULL,", "`b` date NOT NULL,", "`c` time NOT NULL DEFAULT '00:00:00',", "`d` datetime NOT NULL,",
		"`e` datetime(3) NOT NULL,", "`f` datetime NOT NULL,", "`g` bigint NOT NULL DEFAULT '0',", "`l` double NOT NULL DEFAULT '0',",
		"`m` varchar(36) DEFAULT NULL",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE ct1 = %s, want it to hold %s", got, want)
		}
	}
}
