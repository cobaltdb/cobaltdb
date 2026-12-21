package engine

import (
	"context"
	"strings"
	"testing"
)

// SET NAMES and the character set variables refuse what MySQL 8.4
// refuses: an unknown character set (1115) and, for the client side, the
// sets that are not ASCII-compatible (1231); the session's codecs follow
// what is accepted.
func TestSessionCharsetErrors(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	ctx := WithSession(context.Background(), sess)
	refused := []struct{ sql, msg string }{
		{"SET NAMES foo", "Unknown character set: 'foo'"},
		{"SET CHARACTER SET 'nosuch'", "Unknown character set: 'nosuch'"},
		{"SET NAMES ucs2", "Variable 'character_set_client' can't be set to the value of 'ucs2'"},
		{"SET character_set_client = utf16", "Variable 'character_set_client' can't be set to the value of 'utf16'"},
		{"SET character_set_results = bogus", "Unknown character set: 'bogus'"},
	}
	for _, c := range refused {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.msg)
		}
	}
	if sess.ClientCodec() != nil || sess.ResultsCodec() != nil {
		t.Fatal("refused statements changed the session's character sets")
	}
	for _, q := range []string{"SET NAMES sjis", "SET character_set_results = utf16le", "SET NAMES utf8 COLLATE utf8_bin", "SET character_set_results = NULL", "SET NAMES DEFAULT"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "SET NAMES cp932"); err != nil {
		t.Fatal(err)
	}
	if c := sess.ClientCodec(); c == nil || c.Name() != "cp932" {
		t.Errorf("client codec after SET NAMES cp932 = %v", c)
	}
	rows, err := db.Query(ctx, "SELECT @@collation_connection")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var coll string
	if !rows.Next() || rows.Scan(&coll) != nil || coll != "cp932_japanese_ci" {
		t.Errorf("@@collation_connection = %q, want cp932_japanese_ci", coll)
	}
	if _, err := db.Exec(ctx, "SET character_set_results = utf16"); err != nil {
		t.Fatal(err)
	}
	if c := sess.ResultsCodec(); c == nil || c.Name() != "utf16" || sess.ClientCodec().Name() != "cp932" {
		t.Errorf("results codec after SET character_set_results = utf16: %v", c)
	}
}
