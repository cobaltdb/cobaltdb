package integration

import (
	"strings"
	"testing"
)

// Table definitions were parsed with the session's values substituted for
// DATABASE(), CURRENT_USER(), CONNECTION_ID(), LAST_INSERT_ID() and @v
// (whenever the session had a database or variables, as every MySQL
// connection does): DEFAULT (database()) was stored as DEFAULT ('shop'),
// and CHECK/generated/DEFAULT expressions MySQL refuses were accepted with
// the value frozen in. DEFAULT also took LAST_INSERT_ID(), VERSION(),
// SLEEP() ... (3770), and functional key parts reported their hidden
// column (3763) instead of MySQL's 3758 naming the index.
func TestTableDefinitionsKeepSessionFunctions(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	creator := sessionWith("shop", "alice", 6)
	mustExec(t, db, creator, "SET @v = 3")
	mustExec(t, db, creator, "CREATE TABLE sd (id INT PRIMARY KEY, d VARCHAR(64) DEFAULT (DATABASE()), u VARCHAR(300) DEFAULT (CURRENT_USER()))")
	got := rowsToStr(t, db, creator, "SELECT COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'sd' AND COLUMN_NAME <> 'id' ORDER BY ORDINAL_POSITION")
	if want := "d|database();u|current_user()"; got != want {
		t.Errorf("defaults = %s, want %s", got, want)
	}
	reader := sessionWith("shop", "bob", 9)
	mustExec(t, db, reader, "INSERT INTO sd (id) VALUES (1)")
	if got, want := rowsToStr(t, db, reader, "SELECT d, u FROM sd"), "shop|bob@%"; got != want {
		t.Errorf("inserted defaults = %s, want %s", got, want)
	}

	for sql, want := range map[string]string{
		"CREATE TABLE c1 (a VARCHAR(64), CHECK (a <> CURRENT_USER()))":        "An expression of a check constraint 'c1_chk_1' contains disallowed function: current_user.",
		"CREATE TABLE c2 (a INT, b BIGINT AS (CONNECTION_ID()))":              "Expression of generated column 'b' contains a disallowed function: connection_id.",
		"CREATE TABLE c3 (a INT DEFAULT (@v))":                                "Default value expression of column 'a' cannot refer user or system variables.",
		"ALTER TABLE sd ADD CHECK (id > CONNECTION_ID())":                     "An expression of a check constraint 'sd_chk_1' contains disallowed function: connection_id.",
		"ALTER TABLE sd ADD COLUMN e INT DEFAULT (@v)":                        "Default value expression of column 'e' cannot refer user or system variables.",
		"CREATE TABLE c4 (a INT DEFAULT (LAST_INSERT_ID()))":                  "Default value expression of column 'a' contains a disallowed function: last_insert_id.",
		"CREATE TABLE c5 (a VARCHAR(20) DEFAULT (VERSION()))":                 "Default value expression of column 'a' contains a disallowed function: version().",
		"CREATE TABLE c6 (a INT DEFAULT (SLEEP(0)))":                          "Default value expression of column 'a' contains a disallowed function: sleep.",
		"CREATE INDEX fi ON sd ((id + NOW()))":                                "Expression of functional index 'fi' contains a disallowed function.",
		"CREATE TABLE c7 (a INT, KEY k2 ((a + CONNECTION_ID())))":             "Expression of functional index 'k2' contains a disallowed function.",
		"ALTER TABLE sd ADD INDEX k3 ((id + (SELECT 1)))":                     "Expression of functional index 'k3' contains a disallowed function.",
		"ALTER TABLE sd ADD UNIQUE KEY k4 ((id + @v))":                        "Default value expression of column 'k4' cannot refer user or system variables.",
		"CREATE TABLE c8 (a INT, KEY k5 ((SUM(a))))":                          "Invalid use of group function",
		"CREATE TABLE c9 (a VARCHAR(40) DEFAULT (UUID()), b INT DEFAULT (0))": "",
	} {
		_, err := db.Exec(creator, sql)
		switch {
		case want == "" && err != nil:
			t.Errorf("%s: %v", sql, err)
		case want != "" && (err == nil || err.Error() != want):
			t.Errorf("%s: err = %v, want %q", sql, err, want)
		}
	}
	if strings.Contains(rowsToStr(t, db, creator, "SHOW CREATE TABLE sd"), "shop") {
		t.Error("SHOW CREATE TABLE sd holds the creating session's database name")
	}
}
