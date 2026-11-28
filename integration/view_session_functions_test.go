package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func sessionWith(db, user string, id int64) context.Context {
	s := engine.NewSession()
	s.SetSystemVariable("database", db)
	s.SetSystemVariable("current_user", user+"@%")
	s.SetSystemVariable("session_user", user+"@localhost")
	s.SetSystemVariable("connection_id", id)
	return engine.WithSession(context.Background(), s)
}

// A view's DATABASE(), CURRENT_USER(), USER() and CONNECTION_ID() were
// replaced by the creating session's values when CREATE VIEW was parsed,
// so the view returned them to every later reader and SHOW CREATE VIEW
// printed 'shop' and 6 (MySQL keeps the calls). Variables were stored the
// same way, where MySQL refuses the view (1351).
func TestViewKeepsSessionFunctions(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	creator := sessionWith("shop", "alice", 6)
	mustExec(t, db, creator, "CREATE VIEW vs AS SELECT DATABASE() AS d, CURRENT_USER() AS c, USER() AS u, CONNECTION_ID() AS i")
	def := rowsToStr(t, db, creator, "SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_NAME = 'vs'")
	if want := "select database() AS `d`,current_user() AS `c`,user() AS `u`,connection_id() AS `i`"; def != want {
		t.Errorf("view definition = %s, want %s", def, want)
	}
	reader := sessionWith("shop", "bob", 9)
	if got, want := rowsToStr(t, db, reader, "SELECT * FROM vs"), "shop|bob@%|bob@localhost|9"; got != want {
		t.Errorf("SELECT * FROM vs = %s, want %s", got, want)
	}

	creator2 := sessionWith("shop", "alice", 6)
	mustExec(t, db, creator2, "SET @x = 5")
	for _, body := range []string{"SELECT @x AS a", "SELECT @@sql_mode AS m", "SELECT (@r := 1) AS r", "SELECT 1 FROM vs WHERE i = @x"} {
		_, err := db.Exec(creator2, "CREATE VIEW vbad AS "+body)
		if err == nil || !strings.Contains(err.Error(), "View's SELECT contains a variable or parameter") {
			t.Errorf("CREATE VIEW AS %s: err = %v, want 1351", body, err)
		}
	}
}

// CREATE TABLE ... AS SELECT of session functions typed the substituted
// value: DATABASE() of 'shop' was varchar(4) NOT NULL and CONNECTION_ID()
// an int; an empty string literal was text. MySQL 8.4's types:
func TestSessionFunctionResultTypes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := sessionWith("shop", "alice", 6)
	mustExec(t, db, ctx, "CREATE TABLE cs AS SELECT DATABASE() d, SCHEMA() s, CURRENT_USER() c, USER() u, SESSION_USER() su, "+
		"CONNECTION_ID() i, LAST_INSERT_ID() l, ROW_COUNT() r, FOUND_ROWS() f, '' e, IF(1, '', '') ie")
	const want = "d|varchar(64)|YES;s|varchar(64)|YES;c|varchar(288)|YES;u|varchar(288)|YES;su|varchar(288)|YES;" +
		"i|bigint unsigned|NO;l|bigint unsigned|NO;r|bigint|NO;f|bigint|NO;e|varchar(0)|NO;ie|varchar(0)|NO"
	got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'cs' ORDER BY ORDINAL_POSITION")
	if got != want {
		t.Errorf("column types = %s, want %s", got, want)
	}
}
