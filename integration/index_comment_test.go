package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Index COMMENT options (KEY k (a) COMMENT '...', CREATE INDEX ... COMMENT,
// ALTER TABLE ADD INDEX ... COMMENT) were parsed and dropped: SHOW CREATE
// TABLE lost them, so a dump reloaded without them, and
// information_schema.STATISTICS.INDEX_COMMENT and SHOW INDEX's
// Index_comment were empty. Expected values are MySQL 8.4's.
func TestIndexComments(t *testing.T) {
	path := t.TempDir() + "/ic.db"
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	rows := func(q string) string {
		t.Helper()
		r, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		cols := r.Columns()
		var out []string
		for r.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, fmt.Sprint(v))
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	for _, s := range []string{
		"CREATE TABLE ic (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(10), KEY ka (a) COMMENT 'by a', UNIQUE KEY ub (b) COMMENT 'it''s b')",
		"CREATE INDEX kc ON ic (c) COMMENT 'see c'",
		"ALTER TABLE ic ADD INDEX kab (a, b) COMMENT 'pair'",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	check := func(when string) {
		t.Helper()
		const q = "SELECT INDEX_NAME, INDEX_COMMENT FROM information_schema.STATISTICS WHERE TABLE_NAME = 'ic' AND SEQ_IN_INDEX = 1 ORDER BY INDEX_NAME"
		if got, want := rows(q), "ka by a|kab pair|kc see c|PRIMARY |ub it's b"; got != want {
			t.Errorf("%s: STATISTICS = %q, want %q", when, got, want)
		}
		create := rows("SHOW CREATE TABLE ic")
		for _, want := range []string{
			"UNIQUE KEY `ub` (`b`) COMMENT 'it''s b'",
			"KEY `ka` (`a`) COMMENT 'by a'",
			"KEY `kc` (`c`) COMMENT 'see c'",
			"KEY `kab` (`a`,`b`) COMMENT 'pair'",
		} {
			if !strings.Contains(create, want) {
				t.Errorf("%s: SHOW CREATE TABLE lacks %s:\n%s", when, want, create)
			}
		}
		if got := rows("SHOW INDEX FROM ic WHERE Key_name = 'kc'"); !strings.HasSuffix(got, " see c YES <nil>") {
			t.Errorf("%s: SHOW INDEX kc = %q", when, got)
		}
	}
	check("created")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	check("reopened")
}
