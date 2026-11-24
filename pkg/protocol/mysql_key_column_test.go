package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A CREATE TABLE key, full-text key or foreign key on a column the table
// lacks is MySQL's 1072 "Key column 'c' doesn't exist in table" (they
// were 1105 with the engine's text).
func TestCreateTableKeyOnMissingColumn(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE k1 (a INT, KEY k (zz))",
		"CREATE TABLE k2 (a TEXT, FULLTEXT KEY ft (zz))",
		"CREATE TABLE k3 (a INT, FOREIGN KEY (zz) REFERENCES k3 (a))",
	} {
		_, err := db.Exec(ctx, sql)
		if err == nil {
			t.Fatalf("%s succeeded", sql)
		}
		if code, msg := mysqlErrorText(err, "db"); code != 1072 || msg != "Key column 'zz' doesn't exist in table" {
			t.Errorf("%s: %d %q", sql, code, msg)
		}
	}
}
