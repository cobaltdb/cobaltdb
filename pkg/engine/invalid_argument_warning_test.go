package engine

import (
	"strings"
	"testing"
)

// UNHEX and the INET functions warn 1411 for an argument that is no value
// of their kind, naming it as MySQL prints it, and a strict data change
// fails with it, as in MySQL 8.4.
func TestInvalidArgumentWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT UNHEX('GG'), INET_ATON(''), INET6_ATON(' 1.2.3.4'), INET6_NTOA('abc'), INET6_NTOA(1), INET_NTOA(-1)," +
		" INET_NTOA(4294967296), INET_NTOA(1.5), UNHEX('ABC') IS NULL, INET_ATON('1.2')"
	if got, want := queryRowsText(t, db, ctx, q), "<nil>,<nil>,<nil>,<nil>,<nil>,<nil>,<nil>,0.0.0.2,false,16777218"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	want := "Warning,0,Incorrect string value: ''GG'' for function unhex" +
		" Warning,0,Incorrect string value: '''' for function inet_aton" +
		" Warning,0,Incorrect string value: '' 1.2.3.4'' for function inet6_aton" +
		" Warning,0,Incorrect string value: ''abc'' for function inet6_ntoa" +
		" Warning,0,Incorrect string value: '1' for function inet6_ntoa" +
		" Warning,0,Incorrect integer value: '-(1)' for function inet_ntoa" +
		" Warning,0,Incorrect integer value: '4294967296' for function inet_ntoa"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE uhx (b VARBINARY(10))"); err != nil {
		t.Fatal(err)
	}
	_, err := db.Exec(ctx, "INSERT INTO uhx VALUES (UNHEX('GG'))")
	if err == nil || !strings.Contains(err.Error(), "Incorrect string value: ''GG'' for function unhex") {
		t.Errorf("strict INSERT: got %v, want the 1411 error", err)
	}
}
