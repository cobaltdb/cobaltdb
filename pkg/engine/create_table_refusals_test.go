package engine

import (
	"strings"
	"testing"
)

// CREATE TABLE refusals MySQL 8.4 makes that were accepted: an unknown
// ENGINE (1286, or warnings 1286/1266 without NO_ENGINE_SUBSTITUTION),
// AUTO_INCREMENT on a column that is no integer (1063), the missing
// source of CREATE TABLE ... LIKE named in its 1146, and FULLTEXT keys
// over columns without characters (1283, JSON 3152), and keys naming a
// column twice (1060).
func TestCreateTableRefusals(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	fails := func(sql, want string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	fails("CREATE TABLE e1 (a INT) ENGINE=nope", "Unknown storage engine 'nope'")
	execAll(t, db, ctx, "CREATE TABLE e1 (a INT) ENGINE=MyISAM", "CREATE TABLE e2 (a INT) ENGINE=heap")
	fails("ALTER TABLE e1 ADD b INT, ENGINE=Aria", "Unknown storage engine 'Aria'")
	if got := queryRowsText(t, db, ctx, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'e1'"); got != "1" {
		t.Errorf("columns after the failed ALTER: %s", got)
	}
	execAll(t, db, ctx, "SET sql_mode = ''", "CREATE TABLE e3 (a INT) ENGINE=FEDERATED")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "Warning,0,Unknown storage engine 'FEDERATED' Warning,0,Using storage engine InnoDB for table 'e3'" {
		// (codes are the protocol's: 1286 and 1266, TestMySQLSetValueErrorCodes)
		t.Errorf("warnings: %s", got)
	}
	execAll(t, db, ctx, "SET sql_mode = DEFAULT")

	for _, typ := range []string{"VARCHAR(10)", "DECIMAL(10,0)", "DOUBLE", "DATE", "BIT(8)", "YEAR", "ENUM('a')", "JSON"} {
		fails("CREATE TABLE ai (a "+typ+" AUTO_INCREMENT KEY)", "Incorrect column specifier for column 'a'")
	}
	for i, typ := range []string{"TINYINT(1)", "BOOLEAN", "BIGINT UNSIGNED", "MEDIUMINT ZEROFILL", "SERIAL"} {
		execAll(t, db, ctx, "CREATE TABLE ai"+string(rune('0'+i))+" (a "+typ+" AUTO_INCREMENT KEY)")
	}

	fails("CREATE TABLE e4 LIKE nope", "table 'nope' not found")

	fails("CREATE TABLE ft (a VARCHAR(10), b DATE, FULLTEXT (a, b))", "Column 'b' cannot be part of FULLTEXT index")
	fails("CREATE TABLE ft (a JSON, FULLTEXT (a))", "JSON column 'a' supports indexing only via generated columns")
	execAll(t, db, ctx, "CREATE TABLE ft (a CHAR(3), b TEXT, n INT, FULLTEXT (a, b))")
	fails("ALTER TABLE ft ADD FULLTEXT (n)", "Column 'n' cannot be part of FULLTEXT index")
	fails("CREATE FULLTEXT INDEX f ON ft (n)", "Column 'n' cannot be part of FULLTEXT index")

	for _, sql := range []string{
		"CREATE TABLE dk (a INT, b INT, UNIQUE (a, b, A))",
		"CREATE TABLE dk (a INT, PRIMARY KEY (a, A))",
		"CREATE INDEX i ON ft (a, A)",
		"ALTER TABLE ft ADD PRIMARY KEY (a, A)",
		"CREATE TABLE dk (a TEXT, FULLTEXT (a, A))",
	} {
		fails(sql, "Duplicate column name 'A'")
	}
}
