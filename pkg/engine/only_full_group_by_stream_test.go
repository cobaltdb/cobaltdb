package engine

import (
	"context"
	"strings"
	"testing"
)

// A session that enforces ONLY_FULL_GROUP_BY (the MySQL protocol's) rejects
// an invalid grouped query before a streamed result sends metadata or a
// row, before the COUNT(*)/aggregate fast paths and LIMIT 0, and in
// PrepareColumns (COM_STMT_PREPARE's probe); a valid grouped query still
// streams every row. MySQL 8.4's 1055/1140 texts (group-by-handling.html).
func TestOnlyFullGroupByBeforeStreaming(t *testing.T) {
	db, _ := streamTestDB(t)
	sess := NewSession()
	sess.SetOnlyFullGroupByChecks(true)
	ctx := WithSession(context.Background(), sess)
	for _, tc := range []struct{ q, want string }{
		{"SELECT v, s FROM big GROUP BY v", "Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'cobaltdb.big.s' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
		{"SELECT s, COUNT(*) FROM big", "In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'cobaltdb.big.s'; this is incompatible with sql_mode=only_full_group_by"},
		{"SELECT s, SUM(v) FROM big", "In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'cobaltdb.big.s'; this is incompatible with sql_mode=only_full_group_by"},
		{"SELECT s, COUNT(*) FROM big WHERE 1=0", "In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'cobaltdb.big.s'; this is incompatible with sql_mode=only_full_group_by"},
		{"SELECT v, s FROM big GROUP BY v LIMIT 0", "Expression #2 of SELECT list"},
		{"SELECT v, COUNT(*) FROM big GROUP BY v ORDER BY s", "Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'cobaltdb.big.s'"},
	} {
		f := &fakeStreamer{}
		rows, err := db.Query(WithRowStreamer(ctx, f), tc.q)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error", tc.q)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) || f.started != 0 || len(f.rows) != 0 {
			t.Errorf("%s: %v, started %d, rows %d; want %q before any metadata", tc.q, err, f.started, len(f.rows), tc.want)
		}
		if _, err := db.PrepareColumns(ctx, tc.q, 0); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("PrepareColumns %s: %v, want %q", tc.q, err, tc.want)
		}
	}
	// Valid: grouped by the primary key, so s depends on it.
	q := "SELECT id, s FROM big GROUP BY id"
	want := materialized(t, db, ctx, q)
	f := &fakeStreamer{}
	if _, got := streamed(t, db, ctx, q, f); len(want) != 10000 || strings.Join(got, ";") != strings.Join(want, ";") {
		t.Errorf("%s: streamed rows differ from the materialized ones (%d)", q, len(want))
	}
	// The same statements run in a session that does not enforce it.
	plain := WithSession(context.Background(), NewSession())
	if got := materialized(t, db, plain, "SELECT s, COUNT(*) FROM big WHERE 1=0"); len(got) != 1 {
		t.Errorf("plain session: %v", got)
	}
}
