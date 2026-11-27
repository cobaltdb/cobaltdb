package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBlobKeyNeedsLength pins MySQL 8.4 in MySQL protocol sessions: a key
// over a whole TEXT/BLOB column is 1170 and over a JSON column 3152 (CREATE
// TABLE keys and primary key, CREATE INDEX, ADD INDEX, column UNIQUE, and
// MODIFY/CHANGE of an indexed column); a prefix, FULLTEXT, and an index
// dropped by the same ALTER are fine. Firefly III's migration that indexes
// journal_meta.data (TEXT) gave a key MySQL never has. The embedded API
// keeps indexing TEXT columns, as SQLite does.
func TestBlobKeyNeedsLength(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	sess.SetSequentialUpdateSet(true) // as the MySQL protocol's sessions
	ctx := engine.WithSession(context.Background(), sess)
	mustExec(t, db, ctx, "CREATE TABLE bk (id INT PRIMARY KEY, t TEXT, b BLOB, j JSON, tt TINYTEXT, v VARCHAR(10), mt MEDIUMTEXT)")
	mustExec(t, db, ctx, "CREATE TABLE m1 (id INT PRIMARY KEY, v VARCHAR(10), w VARCHAR(10), j VARCHAR(10), KEY kv (v), KEY kw (w(5)), KEY kj (j))")
	fails := []struct{ q, want string }{
		{"CREATE INDEX i1 ON bk (t)", "BLOB/TEXT column 't' used in key specification without a key length"},
		{"ALTER TABLE bk ADD INDEX i2 (b)", "BLOB/TEXT column 'b' used in key specification without a key length"},
		{"ALTER TABLE bk ADD UNIQUE i3 (t)", "BLOB/TEXT column 't' used in key specification without a key length"},
		{"ALTER TABLE bk ADD INDEX i4 (j)", "JSON column 'j' supports indexing only via generated columns on a specified JSON path."},
		{"ALTER TABLE bk ADD INDEX i5 (tt)", "BLOB/TEXT column 'tt' used in key specification without a key length"},
		{"ALTER TABLE bk ADD INDEX i6 (v, mt)", "BLOB/TEXT column 'mt' used in key specification without a key length"},
		{"CREATE TABLE bk2 (id INT PRIMARY KEY, t TEXT, KEY (t))", "BLOB/TEXT column 't' used in key specification without a key length"},
		{"CREATE TABLE bk3 (id INT, t TEXT, PRIMARY KEY (t))", "BLOB/TEXT column 't' used in key specification without a key length"},
		{"CREATE TABLE bk4 (id INT PRIMARY KEY, t TEXT UNIQUE)", "BLOB/TEXT column 't' used in key specification without a key length"},
		{"ALTER TABLE bk ADD COLUMN n TEXT UNIQUE", "BLOB/TEXT column 'n' used in key specification without a key length"},
		{"ALTER TABLE m1 MODIFY v TEXT", "BLOB/TEXT column 'v' used in key specification without a key length"},
		{"ALTER TABLE m1 MODIFY id TEXT", "BLOB/TEXT column 'id' used in key specification without a key length"},
		{"ALTER TABLE m1 CHANGE j j JSON", "JSON column 'j' supports indexing only via generated columns on a specified JSON path."},
	}
	for _, c := range fails {
		if _, err := db.Exec(ctx, c.q); err == nil || err.Error() != c.want {
			t.Errorf("%s: got %v, want %s", c.q, err, c.want)
		}
	}
	for _, q := range []string{
		"ALTER TABLE bk ADD INDEX i7 (t(10))",
		"ALTER TABLE bk ADD FULLTEXT i8 (t)",
		"CREATE TABLE bp (t TEXT, PRIMARY KEY (t(20)))",
		"ALTER TABLE m1 MODIFY w TEXT",
		"ALTER TABLE m1 MODIFY v TEXT, DROP INDEX kv",
	} {
		mustExec(t, db, ctx, q)
	}
	// The embedded API, without a MySQL session.
	plain := context.Background()
	mustExec(t, db, plain, "CREATE TABLE emb (id INTEGER PRIMARY KEY, name TEXT)")
	mustExec(t, db, plain, "CREATE INDEX emb_name ON emb (name)")
}
