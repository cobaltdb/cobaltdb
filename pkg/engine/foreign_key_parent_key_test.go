package engine

import (
	"strings"
	"testing"
)

func TestForeignKeyNeedsWholeParentKey(t *testing.T) {
	for _, tc := range []struct {
		key   string
		valid bool
	}{
		{"PRIMARY KEY (a, b)", false},
		{"PRIMARY KEY (b, a)", false},
		{"PRIMARY KEY (a(3))", false},
		{"UNIQUE (a(3))", false},
		{"UNIQUE KEY ux (a(3))", false},
		{"PRIMARY KEY (a)", true},
		{"UNIQUE KEY ux (a(20))", true},
		{"PRIMARY KEY (a,b), UNIQUE KEY ux (a)", true},
		{"UNIQUE KEY short_key (a(3)), UNIQUE KEY full_key (a)", true},
	} {
		t.Run(tc.key, func(t *testing.T) {
			db, ctx := mysqlWriteSession(t)
			execAll(t, db, ctx, "CREATE TABLE p (a VARCHAR(20), b INT, "+tc.key+")", "CREATE TABLE existing_child (a VARCHAR(20))")
			for _, stmt := range []string{
				"CREATE TABLE new_child (a VARCHAR(20), FOREIGN KEY (a) REFERENCES p(a))",
				"ALTER TABLE existing_child ADD CONSTRAINT fk_existing FOREIGN KEY (a) REFERENCES p(a)",
			} {
				_, err := db.Exec(ctx, stmt)
				if tc.valid {
					if err != nil {
						t.Errorf("%s: %v", stmt, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), "Missing unique key") {
					t.Errorf("%s: expected missing unique key, got %v", stmt, err)
				}
			}
		})
	}
}

func TestForeignKeyIgnoresHiddenPrefixHelper(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE p (a VARCHAR(20) COLLATE utf8mb4_general_ci, PRIMARY KEY (a(3)))")
	_, err := db.Exec(ctx, "CREATE TABLE c (a VARCHAR(20) COLLATE utf8mb4_general_ci, FOREIGN KEY (a) REFERENCES p(a))")
	if err == nil || !strings.Contains(err.Error(), "Missing unique key") {
		t.Fatalf("expected missing unique key, got %v", err)
	}
}
