package engine

import (
	"context"
	"strings"
	"testing"
)

func TestScalarSubqueryOuterColumnTypeHints(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE TABLE outer_types (id INT PRIMARY KEY)`,
		`INSERT INTO outer_types VALUES (1), (2)`,
		`CREATE TABLE inner_big (id BIGINT PRIMARY KEY)`,
		`INSERT INTO inner_big VALUES (10)`,
	} {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	cases := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "one level unqualified",
			sql:  `SELECT (SELECT id) AS one_id FROM outer_types ORDER BY id`,
			want: "INT",
		},
		{
			name: "two levels unqualified",
			sql:  `SELECT (SELECT (SELECT id)) AS deep_id FROM outer_types ORDER BY id`,
			want: "INT",
		},
		{
			name: "two levels qualified",
			sql:  `SELECT (SELECT (SELECT outer_types.id)) AS q_id FROM outer_types ORDER BY id`,
			want: "INT",
		},
		{
			name: "nearest inner scope shadows outer",
			sql:  `SELECT (SELECT id FROM inner_big LIMIT 1) AS inner_id FROM outer_types ORDER BY id`,
			want: "BIGINT",
		},
		{
			name: "qualified outer reference past shadowing inner table",
			sql:  `SELECT (SELECT outer_types.id FROM inner_big LIMIT 1) AS outer_id FROM outer_types ORDER BY id`,
			want: "INT",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(ctx, tc.sql)
			if err != nil {
				t.Fatalf("Query %q: %v", tc.sql, err)
			}
			defer rows.Close()
			got := strings.Join(rows.ColumnTypeHints(), "|")
			if got != tc.want {
				t.Fatalf("ColumnTypeHints(%q) = %q, want %q", tc.sql, got, tc.want)
			}
		})
	}
}
