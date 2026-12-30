package engine

import (
	"strings"
	"testing"
)

func TestForeignKeyParentIndexDrop(t *testing.T) {
	for _, tc := range []struct {
		key, drop string
	}{
		{"PRIMARY KEY (a)", "ALTER TABLE p DROP PRIMARY KEY"},
		{"UNIQUE KEY ux (a)", "DROP INDEX ux ON p"},
		{"UNIQUE KEY ux (a)", "ALTER TABLE p DROP INDEX ux"},
	} {
		for _, alt := range []string{"KEY alt (a)", "UNIQUE KEY alt (a,b)", "UNIQUE KEY alt (a(3))", "UNIQUE KEY alt (a)"} {
			t.Run(tc.drop+"/"+alt, func(t *testing.T) {
				db, ctx := mysqlWriteSession(t)
				execAll(t, db, ctx, "CREATE TABLE p (a VARCHAR(20) NOT NULL, b INT, "+tc.key+", "+alt+")",
					"CREATE TABLE c (a VARCHAR(20), FOREIGN KEY (a) REFERENCES p(a))")
				_, err := db.Exec(ctx, tc.drop)
				if alt == "UNIQUE KEY alt (a)" {
					if err != nil {
						t.Fatal(err)
					}
				} else if err == nil || !strings.Contains(err.Error(), "needed in a foreign key constraint") {
					t.Fatalf("expected foreign key dependency, got %v", err)
				}
			})
		}
	}
}

func TestForeignKeyParentIndexReplacement(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (a VARCHAR(20), UNIQUE KEY ux (a))",
		"CREATE TABLE c (a VARCHAR(20), FOREIGN KEY (a) REFERENCES p(a))",
		"INSERT INTO p VALUES ('abc')")
	_, err := db.Exec(ctx, "ALTER TABLE p DROP INDEX ux, ADD KEY alt (a)")
	if err == nil || !strings.Contains(err.Error(), "needed in a foreign key constraint") {
		t.Fatalf("expected foreign key dependency, got %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO p VALUES ('abc')"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("expected original uniqueness after failed ALTER, got %v", err)
	}
	execAll(t, db, ctx, "ALTER TABLE p DROP INDEX ux, ADD UNIQUE KEY alt (a)", "INSERT INTO c VALUES ('abc')")
}

func TestForeignKeyChildIndexPrefix(t *testing.T) {
	for _, tc := range []struct {
		key      string
		implicit bool
	}{
		{"PRIMARY KEY (a(3))", true},
		{"UNIQUE KEY ix (a(3))", true},
		{"KEY ix (a(3), b)", true},
		{"KEY ix (a, b(3))", false},
		{"KEY ix (a(20))", false},
	} {
		t.Run(tc.key, func(t *testing.T) {
			db, ctx := mysqlWriteSession(t)
			execAll(t, db, ctx, "CREATE TABLE p (a VARCHAR(20) PRIMARY KEY)",
				"CREATE TABLE c (a VARCHAR(20) NOT NULL, b VARCHAR(20), "+tc.key+", CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(a))",
				"ALTER TABLE c ADD UNIQUE KEY short_key (a(2))")
			got := false
			for _, idx := range db.catalog.GetTableIndexes("c") {
				got = got || idx.Implicit
			}
			if got != tc.implicit {
				t.Fatalf("implicit index = %v, want %v", got, tc.implicit)
			}
		})
	}
}
