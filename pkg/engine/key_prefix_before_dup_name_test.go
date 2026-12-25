package engine

import (
	"context"
	"strings"
	"testing"
)

// A CREATE TABLE with a bad key prefix length and a repeated key name
// reports the prefix (1089) first, as MySQL prepares key parts before it
// finds a duplicate name.
func TestKeyPrefixBeforeDuplicateKeyName(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	_, err = db.Exec(context.Background(), "CREATE TABLE kp (id INT PRIMARY KEY, a INT, c INT, KEY (c(3)), KEY a (c), KEY a (a))")
	if err == nil || !strings.Contains(err.Error(), "prefix") {
		t.Fatalf("err = %v", err)
	}
}
