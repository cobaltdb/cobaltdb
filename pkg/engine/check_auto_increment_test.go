package engine

import "testing"

// TestCheckRefusesAutoIncrementColumn pins MySQL's 3818: a CHECK
// constraint may not read an AUTO_INCREMENT column (table, column and
// ALTER TABLE ADD CHECK forms).
func TestCheckRefusesAutoIncrementColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE ai1 (a INT AUTO_INCREMENT PRIMARY KEY, b INT, CHECK (a > 0))",
		"CREATE TABLE ai1 (a INT AUTO_INCREMENT PRIMARY KEY CHECK (a > 0), b INT)",
	} {
		if _, err := db.Exec(ctx, q); err == nil || err.Error() != "Check constraint 'ai1_chk_1' cannot refer to an auto-increment column." {
			t.Errorf("%s: %v", q, err)
		}
	}
	execAll(t, db, ctx, "CREATE TABLE ai1 (a INT AUTO_INCREMENT PRIMARY KEY, b INT CHECK (b > 0))")
	if _, err := db.Exec(ctx, "ALTER TABLE ai1 ADD CHECK (a + b > 0)"); err == nil || err.Error() != "Check constraint 'ai1_chk_2' cannot refer to an auto-increment column." {
		t.Errorf("ADD CHECK: %v", err)
	}
}
