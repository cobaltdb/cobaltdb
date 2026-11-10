package integration

import "testing"

// FreshRSS stores article bodies with COMPRESS() and reads them with
// UNCOMPRESS(); every new article failed with "unknown function:
// COMPRESS". The format is MySQL's: four little-endian length bytes and a
// zlib stream, so values move between the servers (MySQL decodes ours
// and the engine decodes MySQL's).
func TestCompressFunctions(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"round trip", "SELECT UNCOMPRESS(COMPRESS('Ünïcode text 🚀')), UNCOMPRESSED_LENGTH(COMPRESS(REPEAT('a', 1000)))", "Ünïcode text 🚀|1000"},
		{"empty and null", "SELECT HEX(COMPRESS('')), COMPRESS(NULL), UNCOMPRESS(''), UNCOMPRESSED_LENGTH('')", "|NULL||0"},
		{"invalid", "SELECT UNCOMPRESS('garbage')", "NULL"},
		{"mysql's bytes", "SELECT UNCOMPRESS(UNHEX('05000000789CCB48CDC9C90700062C0215'))", "hello"},
		{"length prefix", "SELECT HEX(LEFT(COMPRESS('hello'), 4))", "05000000"},
	})
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, b MEDIUMBLOB)")
	mustExec(t, db, ctx, "INSERT INTO c VALUES (1, COMPRESS('stored body'))")
	if got := rowsToStr(t, db, ctx, "SELECT UNCOMPRESS(b) FROM c"); got != "stored body" {
		t.Fatalf("stored: %s", got)
	}
}
