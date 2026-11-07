package query

import "testing"

// The BEGIN ... END body of CREATE EVENT and ALTER EVENT was split at its
// semicolons, and so were mysqldump's bodies written as /*!50106 CREATE*/
// ... (the version comment hid the CREATE).
func TestSplitStatementsKeepsEventBodies(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want int
	}{
		{"CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN DELETE FROM t; INSERT INTO l VALUES (1); END; SELECT 1;", 2},
		{"ALTER EVENT e DO BEGIN DELETE FROM t; DELETE FROM u; END; SELECT 1;", 2},
		{"/*!50106 CREATE*/ /*!50117 DEFINER=`root`@`localhost`*/ /*!50106 EVENT `e` ON SCHEDULE EVERY 1 DAY DO BEGIN DELETE FROM t; END */; SELECT 1;", 2},
		{"/*!50003 CREATE*/ /*!50003 TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; SET NEW.b = 2; END */; SELECT 1;", 2},
	} {
		if got := SplitStatements(tc.sql); len(got) != tc.want {
			t.Errorf("%s\n split into %d: %q", tc.sql, len(got), got)
		}
	}
}
