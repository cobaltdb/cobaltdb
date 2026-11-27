package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A CREATE TABLE key, full-text key, foreign key or added primary key on a
// column the table lacks is MySQL's 1072 "Key column 'c' doesn't exist in table" (they
// were 1105 with the engine's text).
func TestCreateTableKeyOnMissingColumn(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, setup := range []string{"CREATE TABLE kp (id INT PRIMARY KEY, a INT)", "CREATE TABLE kn (id INT, a INT)"} {
		if _, err := db.Exec(ctx, setup); err != nil {
			t.Fatal(err)
		}
	}
	for _, sql := range []string{
		"CREATE TABLE k1 (a INT, KEY k (zz))",
		"CREATE TABLE k2 (a TEXT, FULLTEXT KEY ft (zz))",
		"CREATE TABLE k3 (a INT, FOREIGN KEY (zz) REFERENCES k3 (a))",
		// ADD PRIMARY KEY over a missing column (it was 1176, a missing
		// key's code).
		"ALTER TABLE kp DROP PRIMARY KEY, ADD PRIMARY KEY (id, zz)",
		"ALTER TABLE kn ADD PRIMARY KEY (zz)",
		// Full-text keys added to a table (they were 1054).
		"ALTER TABLE kn ADD FULLTEXT (zz)",
		"CREATE FULLTEXT INDEX fz ON kn (zz)",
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
