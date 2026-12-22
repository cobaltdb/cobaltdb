package query

import "testing"

// MySQL 8.4 reads exactly five version digits after /*!, skips the
// comment of a newer version, names select items without the markers and
// warns (4164) for each version not followed by whitespace.
func TestVersionCommentsAsMySQLReadsThem(t *testing.T) {
	cases := []struct {
		sql      string
		names    []string
		warnings int
	}{
		{"SELECT 1 /*!80000+1*/", []string{"1 +1"}, 1},
		{"SELECT 1 /*!80000 +1*/", []string{"1  +1"}, 0},
		{"SELECT 1 /*! +1*/", []string{"1  +1"}, 0},
		{"SELECT 1 /*!90000 +1*/", []string{"1"}, 0},
		{"SELECT 1 /*!90000+1*/", []string{"1"}, 1},
		{"SELECT 1 /*!90000 x*/ + 1", []string{"1  + 1"}, 0},
		{"SELECT 1 /*!80000 + 2*/ + 1", []string{"1  + 2 + 1"}, 0},
		{"SELECT 1 /* c */ + 1", []string{"1 /* c */ + 1"}, 0},
		{"SELECT 1 /*!80000 /* c */ + 2*/ + 1", []string{"1  /* c */ + 2 + 1"}, 0},
		{"SELECT 1 /*!80000+1*/, 2 /*!80000+2*/", []string{"1 +1", "2 +2"}, 2},
		{"SELECT 1 /*!80000 +1*/ /*!80000+1*/", []string{"1  +1 +1"}, 1},
		{"SELECT 1 /*!80000*/", []string{"1"}, 1},
		{"SELECT '/*!80000x*/'", []string{"/*!80000x*/"}, 0},
	}
	for _, c := range cases {
		stmt, err := Parse(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		sel, ok := stmt.(*SelectStmt)
		if !ok {
			t.Fatalf("%s: %T", c.sql, stmt)
		}
		got := sel.ColumnText
		if got == nil {
			got = make([]string, len(sel.Columns))
		}
		if len(got) != len(c.names) {
			t.Fatalf("%s: names %q, want %q", c.sql, got, c.names)
		}
		for i := range got {
			if got[i] != c.names[i] {
				t.Errorf("%s: name %d = %q, want %q", c.sql, i, got[i], c.names[i])
			}
		}
		if n := VersionCommentWarnings(c.sql); n != c.warnings {
			t.Errorf("%s: %d warnings, want %d", c.sql, n, c.warnings)
		}
	}
}

func TestVersionCommentNewerVersionIsAComment(t *testing.T) {
	stmt, err := Parse("SELECT 1 /*!90000 + 1*/ AS v")
	if err != nil {
		t.Fatal(err)
	}
	sel := stmt.(*SelectStmt)
	if len(sel.Columns) != 1 {
		t.Fatalf("columns %d", len(sel.Columns))
	}
	if a, ok := sel.Columns[0].(*AliasExpr); !ok || a.Alias != "v" {
		t.Fatalf("column %#v", sel.Columns[0])
	}
	if _, ok := sel.Columns[0].(*AliasExpr).Expr.(*NumberLiteral); !ok {
		t.Fatalf("expression %T, want the literal 1 alone", sel.Columns[0].(*AliasExpr).Expr)
	}
	// Five digits only: /*!800001 is version 80000 followed by 1.
	if _, err := Parse("SELECT 1 /*!800001*/"); err == nil {
		t.Fatal("SELECT 1 /*!800001*/ parsed; MySQL reads SELECT 1 1, a syntax error")
	}
	if got := StripExecutableComments("CREATE VIEW v AS SELECT 1 /*!90000 + 1*/ /*!80000 + 2*/"); got != "CREATE VIEW v AS SELECT 1   + 2" {
		t.Fatalf("StripExecutableComments = %q", got)
	}
}
