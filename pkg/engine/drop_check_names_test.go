package engine

import (
	"context"
	"strings"
	"testing"
)

// Unnamed CHECK constraints are named t_chk_1, t_chk_2, ... by SHOW CREATE
// TABLE and information_schema. Several things differed from MySQL:
//   - DROP CHECK t_chk_N did not find them;
//   - named constraints consumed a number;
//   - dropping one renumbered the others;
//   - DROP COLUMN of a column a CHECK reads, and DROP CHECK/CONSTRAINT of a
//     missing name, had messages unlike MySQL's 3959, 3821 and 3940.
//
// Expectations are MySQL 8.4's.
func TestDropCheckByGeneratedName(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT CHECK (b > 0), CHECK (a < 100), CONSTRAINT named_chk CHECK (a + b < 150), CHECK (a >= 0))"); err != nil {
		t.Fatal(err)
	}
	names := func() string {
		t.Helper()
		rows, err := db.Query(ctx, "SELECT CONSTRAINT_NAME FROM information_schema.CHECK_CONSTRAINTS ORDER BY 1")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var n string
			if err := rows.Scan(&n); err != nil {
				t.Fatal(err)
			}
			out = append(out, n)
		}
		return strings.Join(out, ",")
	}
	if got := names(); got != "c_chk_1,c_chk_2,c_chk_3,named_chk" {
		t.Fatalf("check names %s", got)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE c DROP COLUMN a"); err == nil || !strings.Contains(err.Error(), "uses column 'a', hence column cannot be dropped or renamed") {
		t.Errorf("DROP COLUMN a: %v", err)
	}
	for _, q := range []string{"ALTER TABLE c DROP CHECK c_chk_2", "INSERT INTO c VALUES (1, 120, 1)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	// The others keep their names.
	if got := names(); got != "c_chk_1,c_chk_3,named_chk" {
		t.Fatalf("after DROP CHECK c_chk_2: %s", got)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE c DROP CHECK c_chk_3"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (2, -1, 1)"); err != nil {
		t.Fatalf("a >= 0 still enforced after DROP CHECK c_chk_3: %v", err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE c DROP CHECK nope"); err == nil || err.Error() != "Check constraint 'nope' is not found in the table." {
		t.Errorf("DROP CHECK nope: %v", err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE c DROP CONSTRAINT nope"); err == nil || err.Error() != "Constraint 'nope' does not exist." {
		t.Errorf("DROP CONSTRAINT nope: %v", err)
	}
}
