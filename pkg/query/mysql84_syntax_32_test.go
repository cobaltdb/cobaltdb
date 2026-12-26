package query

import "testing"

func TestMySQL84ReservedWordsAndDollarIdentifiers(t *testing.T) {
	reject := []string{
		"CREATE TABLE kw_qualify (qualify INT)",
		"CREATE TABLE kw_tablesample (tablesample INT)",
		"SELECT 1 AS qualify",
		"SELECT 1 AS tablesample",
		"SELECT 1 AS $a$",
		"SELECT 1 AS $$",
		"SELECT 1 AS $foo$bar",
	}
	for _, sql := range reject {
		if _, err := Parse(sql); err == nil {
			t.Errorf("Parse(%q) succeeded, want MySQL 8.4 syntax error", sql)
		}
	}

	accept := []string{
		"CREATE TABLE kw_qualify (`qualify` INT)",
		"CREATE TABLE kw_tablesample (`tablesample` INT)",
		"CREATE TABLE kw_master_bind (master_bind INT)",
		"CREATE TABLE kw_manual (manual INT)",
		"SELECT 1 AS `qualify`",
		"SELECT 1 AS `tablesample`",
		"SELECT 1 AS `$a$`",
		"SELECT 1 AS a$b",
		"SELECT 1 AS $a",
	}
	for _, sql := range accept {
		if _, err := Parse(sql); err != nil {
			t.Errorf("Parse(%q) failed: %v", sql, err)
		}
	}

	for _, kw := range []string{"qualify", "QUALIFY", "tablesample", "TABLESAMPLE"} {
		if !NeedsQuoting(kw) {
			t.Errorf("NeedsQuoting(%q) = false, want true", kw)
		}
	}
	for _, nonKw := range []string{"master_bind", "manual"} {
		if NeedsQuoting(nonKw) {
			t.Errorf("NeedsQuoting(%q) = true, want false", nonKw)
		}
	}
}
