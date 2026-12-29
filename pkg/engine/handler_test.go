package engine

import (
	"strings"
	"testing"
)

// TestHandlerStatements: HANDLER OPEN/READ/CLOSE read a table in index
// order with a cursor, as MySQL 8.4 does.
func TestHandlerStatements(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE h (id INT PRIMARY KEY, k INT, j INT, v VARCHAR(5), KEY kj (k, j))",
		"INSERT INTO h VALUES (1,30,1,'a'),(2,10,2,'b'),(3,NULL,1,'c'),(4,20,1,'d'),(5,10,1,'e'),(6,10,NULL,'f')",
		"CREATE VIEW hv AS SELECT 1",
		"HANDLER h OPEN AS x")
	for _, c := range []struct{ q, want string }{
		{"HANDLER x READ FIRST", "1,30,1,a"},
		{"HANDLER x READ NEXT LIMIT 2", "2,10,2,b 3,<nil>,1,c"},
		{"HANDLER x READ kj FIRST", "3,<nil>,1,c"},
		{"HANDLER x READ kj NEXT LIMIT 3", "6,10,<nil>,f 5,10,1,e 2,10,2,b"},
		{"HANDLER x READ kj = (10) LIMIT 5", "6,10,<nil>,f 5,10,1,e 2,10,2,b"},
		{"HANDLER x READ kj NEXT", "4,20,1,d"},
		{"HANDLER x READ kj PREV", "2,10,2,b"},
		{"HANDLER x READ kj LAST", "1,30,1,a"},
		{"HANDLER x READ kj <= (10, 1) LIMIT 5", "5,10,1,e 6,10,<nil>,f 3,<nil>,1,c"},
		{"HANDLER x READ kj > (10) LIMIT 5", "4,20,1,d 1,30,1,a"},
		{"HANDLER x READ `PRIMARY` = (4)", "4,20,1,d"},
		{"HANDLER x READ `PRIMARY` NEXT", "5,10,1,e"},
		{"HANDLER x READ FIRST WHERE v > 'b' LIMIT 2", "3,<nil>,1,c 4,20,1,d"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"HANDLER x READ nokey FIRST", "Key 'nokey' doesn't exist in table 'x'"},
		{"HANDLER x READ kj = (1,2,3)", "Too many key parts specified; max 2 parts allowed"},
		{"HANDLER h OPEN AS x", "Not unique table/alias: 'x'"},
		{"HANDLER hv OPEN", "is not BASE TABLE"},
		{"HANDLER nope OPEN", "Table 'cobaltdb.nope' doesn't exist"},
		{"HANDLER h READ FIRST", "Unknown table 'h' in HANDLER"},
	} {
		_, err := db.Exec(ctx, c.q)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", c.q, err, c.want)
		}
	}
	execAll(t, db, ctx, "HANDLER x CLOSE")
	if _, err := db.Exec(ctx, "HANDLER x CLOSE"); err == nil || !strings.Contains(err.Error(), "Unknown table 'x' in HANDLER") {
		t.Errorf("second CLOSE: %v", err)
	}
	// A keyless table continues in table order by count.
	execAll(t, db, ctx, "CREATE TABLE h2 (a INT, b VARCHAR(5))",
		"INSERT INTO h2 VALUES (3,'x'),(1,'y'),(2,'z'),(1,'w')", "HANDLER h2 OPEN")
	for _, c := range []struct{ q, want string }{
		{"HANDLER h2 READ FIRST", "3,x"},
		{"HANDLER h2 READ NEXT LIMIT 2", "1,y 2,z"},
		{"HANDLER h2 READ NEXT LIMIT 5", "1,w"},
		{"HANDLER h2 READ NEXT", ""},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	// A dropped table's handler is gone.
	execAll(t, db, ctx, "DROP TABLE h2")
	if _, err := db.Exec(ctx, "HANDLER h2 READ FIRST"); err == nil || !strings.Contains(err.Error(), "Unknown table 'h2' in HANDLER") {
		t.Errorf("READ after DROP: %v", err)
	}
}

// TestHelpAndRoutineCode: HELP finds nothing (no help tables) and SHOW
// PROCEDURE|FUNCTION CODE is MySQL release builds' 1289.
func TestHelpAndRoutineCode(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows, err := db.Query(ctx, "HELP 'contents'")
	if err != nil {
		t.Fatal(err)
	}
	if cols := rows.Columns(); len(cols) != 2 || cols[0] != "name" || cols[1] != "is_it_category" || rows.Next() {
		t.Errorf("HELP: columns %v", cols)
	}
	_ = rows.Close()
	for _, q := range []string{"SHOW PROCEDURE CODE p", "SHOW FUNCTION CODE db.f"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "'SHOW PROCEDURE|FUNCTION CODE' feature is disabled") {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// TestInformationSchemaCharacterSets: MySQL 8.4's character sets and
// collations.
func TestInformationSchemaCharacterSets(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, want string }{
		{"SELECT COUNT(*) FROM information_schema.CHARACTER_SETS", "41"},
		{"SELECT COUNT(*) FROM information_schema.COLLATIONS", "286"},
		{"SELECT DEFAULT_COLLATE_NAME, MAXLEN FROM information_schema.CHARACTER_SETS WHERE CHARACTER_SET_NAME = 'latin1'", "latin1_swedish_ci,1"},
		{"SELECT ID, IS_DEFAULT, SORTLEN, PAD_ATTRIBUTE FROM information_schema.COLLATIONS WHERE COLLATION_NAME = 'utf8mb4_0900_ai_ci'", "255,Yes,0,NO PAD"},
		{"SELECT ID, IS_DEFAULT FROM information_schema.COLLATIONS WHERE COLLATION_NAME = 'utf8mb4_general_ci'", "45,"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
}
