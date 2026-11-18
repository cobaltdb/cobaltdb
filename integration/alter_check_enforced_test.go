package integration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// checkName is the name of the CHECK constraint err reports as violated.
func checkName(err error) string {
	var ce *catalog.CheckError
	if errors.As(err, &ce) {
		return ce.Name
	}
	return ""
}

// TestAlterCheckEnforced pins MySQL 8.4's ALTER TABLE ... ALTER CHECK
// name [NOT] ENFORCED, which failed to parse ("expected SET DEFAULT or
// DROP DEFAULT after ALTER COLUMN CHECK"): NOT ENFORCED stops checking
// the constraint (named or generated t_chk_N; ALTER CONSTRAINT too), and
// ENFORCED keeps it.
func TestAlterCheckEnforced(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE d1 (id INT PRIMARY KEY, a INT, b VARCHAR(5), CHECK (a >= 0), CONSTRAINT ck_b CHECK (b <> ''))")
	mustExec(t, db, ctx, "ALTER TABLE d1 ALTER CHECK ck_b ENFORCED")
	if _, err := db.Exec(ctx, "INSERT INTO d1 VALUES (1, 0, '')"); err == nil || !strings.Contains(err.Error(), "ck_b") {
		t.Fatalf("ENFORCED check not checked: %v", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE d1 ALTER CHECK d1_chk_1 NOT ENFORCED")
	mustExec(t, db, ctx, "ALTER TABLE d1 ALTER CONSTRAINT ck_b NOT ENFORCED")
	mustExec(t, db, ctx, "INSERT INTO d1 VALUES (2, -5, '')")
	if got := rowsToStr(t, db, ctx, "SELECT id, a FROM d1"); got != "2|-5" {
		t.Errorf("rows = %s", got)
	}
}

// TestAlterAddUnnamedCheck pins MySQL 8.4's ALTER TABLE ... ADD CHECK
// without a name: it is named t_chk_N past the highest N in use (it was
// refused with "check constraint name is required"), so after DROP CHECK
// c_chk_2 the next one is c_chk_4, not the gap.
func TestAlterAddUnnamedCheck(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE c (id INT, a INT, CHECK (a > 0))",
		"ALTER TABLE c ADD CHECK (a < 100)",
		"ALTER TABLE c ADD CONSTRAINT CHECK (a <> 50)",
		"ALTER TABLE c DROP CHECK c_chk_2",
		"ALTER TABLE c ADD CHECK (a <> 7)",
	} {
		mustExec(t, db, ctx, q)
	}
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME FROM information_schema.CHECK_CONSTRAINTS ORDER BY 1"); got != "c_chk_1;c_chk_3;c_chk_4" {
		t.Errorf("checks = %s", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (1, 7)"); err == nil || !strings.Contains(err.Error(), "c_chk_4") {
		t.Errorf("violation: %v, want c_chk_4", err)
	}
}

// TestCheckNotEnforcedKept pins CHECK ... NOT ENFORCED, which the engine
// dropped (CREATE TABLE, ADD CHECK and ALTER CHECK ... NOT ENFORCED all
// removed the constraint, so ALTER CHECK ... ENFORCED could never bring it
// back and dumps lost it). As in MySQL it is kept unchecked, SHOW CREATE
// TABLE marks it NOT ENFORCED, information_schema reports ENFORCED = NO,
// and enforcing it again checks the rows first (3819).
func TestCheckNotEnforcedKept(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ne (a INT CHECK (a > 0) NOT ENFORCED, b INT, CONSTRAINT bc CHECK (b < 10) NOT ENFORCED)")
	mustExec(t, db, ctx, "INSERT INTO ne VALUES (-1, 20)")
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE ne"); !strings.Contains(got, "CONSTRAINT `bc` CHECK ((`b` < 10)) /*!80016 NOT ENFORCED */") ||
		!strings.Contains(got, "CONSTRAINT `ne_chk_1` CHECK ((`a` > 0)) /*!80016 NOT ENFORCED */") {
		t.Errorf("SHOW CREATE TABLE = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME, ENFORCED FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_NAME = 'ne' ORDER BY 1"); got != "bc|NO;ne_chk_1|NO" {
		t.Errorf("TABLE_CONSTRAINTS = %s", got)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE ne ALTER CHECK bc ENFORCED"); err == nil || !strings.Contains(err.Error(), "bc") {
		t.Fatalf("ENFORCED over a violating row: %v", err)
	}
	mustExec(t, db, ctx, "DELETE FROM ne")
	mustExec(t, db, ctx, "ALTER TABLE ne ALTER CHECK bc ENFORCED")
	if _, err := db.Exec(ctx, "INSERT INTO ne VALUES (-1, 20)"); err == nil || !strings.Contains(err.Error(), "bc") {
		t.Fatalf("re-enforced check not checked: %v", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE ne ADD CONSTRAINT cc CHECK (a <> 5) NOT ENFORCED")
	mustExec(t, db, ctx, "INSERT INTO ne VALUES (5, 1)")
	if got := rowsToStr(t, db, ctx, "SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_NAME = 'cc'"); got == "" {
		t.Errorf("ADD CHECK ... NOT ENFORCED was not kept")
	}
}

// TestColumnCheckDropAndAlter pins DROP CHECK and ALTER CHECK of a
// column-level CHECK, which failed with 3821 ("not found in the table"):
// only table-level checks were looked up. The check an UNSIGNED type
// implies stays.
func TestColumnCheckDropAndAlter(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cc (x INT CHECK (x > 0), z INT UNSIGNED CHECK (z < 100))")
	mustExec(t, db, ctx, "ALTER TABLE cc DROP CHECK cc_chk_1")
	mustExec(t, db, ctx, "INSERT INTO cc VALUES (-1, 1)")
	mustExec(t, db, ctx, "ALTER TABLE cc ALTER CHECK cc_chk_2 NOT ENFORCED")
	mustExec(t, db, ctx, "INSERT INTO cc VALUES (1, 200)")
	if _, err := db.Exec(ctx, "INSERT INTO cc VALUES (1, -1)"); err == nil || !strings.Contains(err.Error(), "Out of range") {
		t.Errorf("UNSIGNED range after NOT ENFORCED: %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME, ENFORCED FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_NAME = 'cc'"); got != "cc_chk_2|NO" {
		t.Errorf("TABLE_CONSTRAINTS = %s", got)
	}
}

// TestCheckNamesFollowDefinitionOrder pins MySQL's generated CHECK names:
// unnamed checks are numbered in the order written, column and table
// checks alike (column checks were numbered first), RENAME TABLE renames
// t_chk_ names with the table, and CREATE TABLE LIKE renumbers them for
// the copy (it kept the source's names).
func TestCheckNamesFollowDefinitionOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s (a INT CHECK (a > 0), b INT, CHECK (a < b), c INT CHECK (c > 1), CONSTRAINT s_chk_9 CHECK (b > 0))")
	if _, err := db.Exec(ctx, "INSERT INTO s VALUES (1, 2, 0)"); checkName(err) != "s_chk_3" {
		t.Errorf("c > 1 violation: %v, want s_chk_3", err)
	}
	mustExec(t, db, ctx, "RENAME TABLE s TO u")
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME, CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS ORDER BY 1"); got != "u_chk_1|(`a` > 0);u_chk_2|(`a` < `b`);u_chk_3|(`c` > 1);u_chk_9|(`b` > 0)" {
		t.Errorf("after RENAME = %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE v LIKE u")
	if got := rowsToStr(t, db, ctx, "SELECT CONSTRAINT_NAME, CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_NAME LIKE 'v%' ORDER BY 1"); got != "v_chk_1|(`a` > 0);v_chk_2|(`a` < `b`);v_chk_3|(`c` > 1);v_chk_4|(`b` > 0)" {
		t.Errorf("CREATE TABLE LIKE = %s", got)
	}
}

// TestUnsignedColumnWithCheckRangeError pins the error of a negative
// value for an UNSIGNED column that has a CHECK of its own: MySQL's 1264
// (the type's range comes first), not a violation of the CHECK (3819).
func TestUnsignedColumnWithCheckRangeError(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE uc (z INT UNSIGNED CHECK (z < 100))")
	if _, err := db.Exec(ctx, "INSERT INTO uc VALUES (-1)"); err == nil || !strings.Contains(err.Error(), "Out of range") {
		t.Errorf("negative UNSIGNED: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO uc VALUES (200)"); checkName(err) != "uc_chk_1" {
		t.Errorf("CHECK violation: %v", err)
	}
}
