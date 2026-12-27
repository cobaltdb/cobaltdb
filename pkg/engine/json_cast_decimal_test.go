package engine

import "testing"

// TestCastDecimalAsJSONKeepsScale pins CAST(decimal AS JSON) writing the
// DECIMAL's digits (1.50), as MySQL does.
func TestCastDecimalAsJSONKeepsScale(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got := queryRowsText(t, db, ctx, "SELECT CAST(1.50 AS JSON), CAST(CAST(1.5 AS DECIMAL(10,3)) AS JSON), JSON_ARRAY(CAST(1.50 AS JSON)), CAST(2.5e0 AS JSON)"); got != "1.50,1.500,[1.50],2.5" {
		t.Errorf("got %q", got)
	}
}

// (Codes are filled in by the protocol's formatter.)
// TestCastDecimalOutOfRange pins MySQL's 1264 for a CAST AS DECIMAL that
// clamps: a warning naming the select item (or '(null)' inside an
// expression) in queries, the error in strict data changes.
func TestCastDecimalOutOfRange(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got := queryRowsText(t, db, ctx, "SELECT CAST(12345 AS DECIMAL(3,0)) AS y"); got != "999" {
		t.Fatalf("got %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "Warning,0,Out of range value for column 'y' at row 1" {
		t.Errorf("warnings %q", got)
	}
	execAll(t, db, ctx, "CREATE TABLE cdx (a DECIMAL(10,2))")
	if _, err := db.Exec(ctx, "INSERT INTO cdx VALUES (CAST(12345 AS DECIMAL(3,0)))"); err == nil || err.Error() != "Out of range value for column '(null)' at row 1" {
		t.Errorf("strict INSERT: %v", err)
	}
}
