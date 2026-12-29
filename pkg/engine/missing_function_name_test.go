package engine

import (
	"strings"
	"testing"
)

// TestMissingFunctionKeepsWrittenName: a call of a function that does not
// exist is 1305 naming it as written (FUNCTION db.NoSuchFn), as MySQL
// does; the catalog's error had it upper-cased and the protocol lowered it.
func TestMissingFunctionKeepsWrittenName(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT NoSuchFn(1)":                          ".NoSuchFn does not exist",
		"SELECT t.a, NoSuchFn(1) FROM (SELECT 1 a) t": ".NoSuchFn does not exist",
		"SELECT nosuch.Fn(1)":                         "FUNCTION nosuch.Fn does not exist",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	if _, err := db.Query(ctx, "SELECT can_access_column(1)"); err == nil || !strings.Contains(err.Error(), "Access to native function 'can_access_column' is rejected.") {
		t.Errorf("can_access_column: %v", err)
	}
}
