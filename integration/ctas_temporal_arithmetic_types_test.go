package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Arithmetic over DATE/DATETIME/TIMESTAMP/TIME/YEAR columns has MySQL's
// static types also with no rows to read (a COM_STMT_PREPARE probe, CREATE
// TABLE ... AS SELECT over an empty table): d + 0 is int, t + 0 bigint,
// y + 0 int unsigned, d + 1.5 DECIMAL(10,1), -s of text DOUBLE; such
// columns were TEXT. An integer literal BIGINT UNSIGNED holds
// (9223372036854775808 to 18446744073709551615) is BIGINT UNSIGNED, not
// DECIMAL. Types are MySQL 8.4's.
func TestCTASTemporalArithmeticTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tc0 (d DATE, t DATETIME, tm TIME, ts TIMESTAMP NULL, y YEAR, s VARCHAR(10))")
	mustExec(t, db, ctx, "CREATE TABLE tc1 AS SELECT d + 0 a, t + 0 b, tm + 0 e, ts + 0 g, y + 0 h, d * 2 i, -s l, -y o, d + t p, d + 1.5 q, y * 2 r, -d k FROM tc0")
	mustExec(t, db, ctx, "CREATE TABLE tc2 AS SELECT 18446744073709551615 a, 9223372036854775808 - 1 b, 18446744073709551616 c, -9223372036854775808 e")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"temporal arithmetic", "SELECT GROUP_CONCAT(COLUMN_NAME, ':', COLUMN_TYPE ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tc1'",
			"a:int,b:bigint,e:int,g:bigint,h:int unsigned,i:int,l:double,o:int,p:bigint,q:decimal(10,1),r:int unsigned,k:double"},
		{"unsigned literals", "SELECT GROUP_CONCAT(COLUMN_NAME, ':', COLUMN_TYPE ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tc2'",
			"a:bigint unsigned,b:bigint unsigned,c:decimal(20,0),e:bigint"},
		{"unsigned literal value", "SELECT a, b FROM tc2", "18446744073709551615|9223372036854775807"},
	})
}
