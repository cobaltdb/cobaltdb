package integration

import (
	"strings"
	"testing"
)

// SHOW SCHEMAS is MySQL's synonym of SHOW DATABASES, LIKE and WHERE
// included; it was a syntax error.
func TestShowSchemasIsShowDatabases(t *testing.T) {
	db, ctx := p2db(t)
	all := rowsToStr(t, db, ctx, "SHOW DATABASES")
	if got := rowsToStr(t, db, ctx, "SHOW SCHEMAS"); got != all || got == "" {
		t.Fatalf("SHOW SCHEMAS = %q, SHOW DATABASES = %q", got, all)
	}
	if got := rowsToStr(t, db, ctx, "SHOW SCHEMAS LIKE 'information%'"); got != "information_schema" {
		t.Fatalf("SHOW SCHEMAS LIKE: %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SHOW SCHEMAS WHERE `Database` = 'information_schema'"); got != "information_schema" {
		t.Fatalf("SHOW SCHEMAS WHERE: %q", got)
	}
}

// SHOW TABLES/DATABASES LIKE 'p' name their first column with the pattern,
// as MySQL does: "Tables_in_db (p)", "Database (p)".
func TestShowLikeColumnHeader(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE xq (a INT)")
	for sql, want := range map[string]string{
		"SHOW TABLES LIKE 'x%'":      " (x%)",
		"SHOW FULL TABLES LIKE 'x%'": " (x%)",
		"SHOW DATABASES LIKE 'inf%'": "Database (inf%)",
		"SHOW SCHEMAS LIKE 'inf%'":   "Database (inf%)",
		"SHOW TABLES WHERE 1":        "",
		"SHOW DATABASES WHERE 1 = 1": "Database",
	} {
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		cols := rows.Columns()
		rows.Close()
		switch {
		case want == "":
			if strings.Contains(cols[0], "(") {
				t.Fatalf("%s: column %q", sql, cols[0])
			}
		case strings.HasPrefix(want, " "):
			if !strings.HasPrefix(cols[0], "Tables_in_") || !strings.HasSuffix(cols[0], want) {
				t.Fatalf("%s: column %q", sql, cols[0])
			}
		case cols[0] != want:
			t.Fatalf("%s: column %q, want %q", sql, cols[0], want)
		}
	}
}
