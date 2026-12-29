package engine

import (
	"context"
	"strings"
	"testing"
)

// A CREATE TABLE with a bad key prefix length and a repeated key name
// reports the first key giving one in definition order, the name first
// for a key giving both, as MySQL prepares its keys one by one.
func TestKeyPrefixBeforeDuplicateKeyName(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, c := range []struct{ defs, want string }{
		{"id INT PRIMARY KEY, a INT, c INT, KEY (c(3)), KEY a (c), KEY a (a)", "prefix"},
		{"a INT, b INT, KEY a (a), KEY a (b(2))", "Duplicate key name"},
		{"a BIGINT UNIQUE KEY, b INT, c INT, KEY a (b), KEY (c(3))", "Duplicate key name"},
	} {
		_, err = db.Exec(context.Background(), "CREATE TABLE kp ("+c.defs+")")
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v", c.defs, err)
		}
	}
}
