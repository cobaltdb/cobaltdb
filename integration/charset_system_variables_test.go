package integration

import "testing"

// MySQL 8.4 reports character_set_system as utf8mb3 and has
// character_set_filesystem (binary); tools that compare the variables
// (connectors checking the metadata charset) read them.
func TestCharacterSetSystemVariables(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, "SELECT @@character_set_system, @@character_set_filesystem"); got != "utf8mb3|binary" {
		t.Errorf("got %q, want utf8mb3|binary", got)
	}
}
