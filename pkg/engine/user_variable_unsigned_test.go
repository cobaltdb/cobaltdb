package engine

import "testing"

// TestUnsignedUserVariable pins a BIGINT UNSIGNED value kept in a user
// variable: it reads back unsigned, as in MySQL, instead of as text.
func TestUnsignedUserVariable(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "SET @big = 18446744073709551615")
	if got := queryRowsText(t, db, ctx, "SELECT @big, @big + 0, @big - 1"); got != "18446744073709551615,18446744073709551615,18446744073709551614" {
		t.Errorf("got %q", got)
	}
}

// TestPrepareOKMessage pins the info text of an SQL PREPARE's OK packet.
func TestPrepareOKMessage(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	res, err := db.Exec(ctx, "PREPARE ps1 FROM 'SELECT 1'")
	if err != nil {
		t.Fatal(err)
	}
	if res.Message() != "Statement prepared" {
		t.Errorf("message %q", res.Message())
	}
}
