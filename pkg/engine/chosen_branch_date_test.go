package engine

import "testing"

// Date functions read an IF/CASE argument through the branch it chooses,
// as MySQL 8.4's get_date does: LAST_DAY(IF(1, 1e3, ' 5 ')) reads the
// date number 1000, not the IF's string '1000'.
func TestDateFunctionsReadChosenBranch(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT LAST_DAY(IF(1, 1e3, ' 5 ')), QUARTER(CASE WHEN 1 THEN FALSE ELSE 'x' END), " +
		"DAY(IF(1, 20240229, 'x')), MONTH(CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 20241105 END), " +
		"HOUR(IF(0, 'x', 123456)), DATEDIFF(IF(1, 20240301, 'x'), 20240229), DAYNAME(CASE WHEN 0 THEN 1 END)"
	if got, want := queryRowsText(t, db, ctx, q), "2000-10-31,0,29,11,12,1,<nil>"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// An IF/CASE choosing a hex or bit literal is its number in number
// contexts (arithmetic, comparisons with numbers, NOT, numeric functions)
// and its bytes in string ones; conditions run once.
func TestHexBranchInNumberContext(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT IF(1, 0x41, '') + 0, NOT IF(1, 0x41, ''), ABS(IF(1, 0x41, 2)), BIT_COUNT(IF(0, 1e3, 0x41)), " +
		"IF(1, b'101', 2) + 0, IF(1, 0x41, 2) = 65, CONCAT(IF(1, 0x41, 2)), IF(0, 0x41, 1.5) + 0, " +
		"CASE 2 WHEN 1 THEN 0x41 WHEN 2 THEN 0x42 END + 0, CAST(IF(1, 0x41, 2) AS SIGNED)"
	if got, want := queryRowsText(t, db, ctx, q), "65,false,65,2,5,true,A,1.5,66,0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "SET @n = 0"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT IF((@n := @n + 1) > 0, 0x41, '') + 0, @n"), "65,1"; got != want {
		t.Errorf("assignment: got %q, want %q", got, want)
	}
}
