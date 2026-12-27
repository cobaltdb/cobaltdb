package engine

import (
	"fmt"
	"strings"
	"testing"
)

// TestDuplicateIndexWarnings: a key repeating an earlier key of its kind
// over the same key parts (prefix and direction included) is MySQL's
// warning 1831; a table's first FULLTEXT key added later warns 124, and
// DISABLE KEYS notes 1031 with a plain OK.
func TestDuplicateIndexWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	warnings := func(q string) string {
		t.Helper()
		execAll(t, db, ctx, q)
		rows, err := db.Query(ctx, "SHOW WARNINGS")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var msgs []string
		for rows.Next() {
			var level, code, msg interface{}
			if err := rows.Scan(&level, &code, &msg); err != nil {
				t.Fatal(err)
			}
			msgs = append(msgs, fmt.Sprint(msg))
		}
		return strings.Join(msgs, "|")
	}
	dup := func(k string) string {
		return "Duplicate index '" + k + "' defined on the table 'cobaltdb.fw'. This is deprecated and will be disallowed in a future release."
	}
	if got, want := warnings("CREATE TABLE fw (a INT, b INT, s VARCHAR(20), KEY k1 (a), KEY k2 (a), UNIQUE (b), UNIQUE ub (b), KEY (s(3)), KEY ks (s(4)), KEY kd (a DESC), KEY kd2 (a DESC))"),
		dup("k2")+"|"+dup("ub")+"|"+dup("kd2"); got != want {
		t.Errorf("CREATE TABLE: %q, want %q", got, want)
	}
	if got, want := warnings("CREATE INDEX k3 ON fw (a)"), dup("k3"); got != want {
		t.Errorf("CREATE INDEX: %q, want %q", got, want)
	}
	if got := warnings("ALTER TABLE fw ADD INDEX k6 (b)"); got != "" {
		t.Errorf("a plain key over a UNIQUE key's columns: %q", got)
	}
	if got, want := warnings("ALTER TABLE fw ADD FULLTEXT (s)"), "InnoDB rebuilding table to add column FTS_DOC_ID"; got != want {
		t.Errorf("first FULLTEXT: %q, want %q", got, want)
	}
	if got, want := warnings("ALTER TABLE fw ADD FULLTEXT ft2 (s)"), dup("ft2"); got != want {
		t.Errorf("second FULLTEXT: %q, want %q", got, want)
	}
	if got, want := warnings("ALTER TABLE fw DISABLE KEYS"), "Table storage engine for 'fw' doesn't have this option"; got != want {
		t.Errorf("DISABLE KEYS: %q, want %q", got, want)
	}
	res, err := db.Exec(ctx, "ALTER TABLE fw ENABLE KEYS")
	if _, _, info := res.RecordsInfo(); err != nil || info {
		t.Errorf("ENABLE KEYS: %v, records info %v", err, info)
	}
}
