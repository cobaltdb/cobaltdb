package query

import (
	"slices"
	"testing"
)

func TestUnnamedUniqueOptionsStayWithTheirKey(t *testing.T) {
	stmt, err := Parse(`CREATE TABLE t (
		a VARCHAR(20), b INT, c INT, d INT, e INT,
		UNIQUE (a(3)), UNIQUE (b) COMMENT 'memo', UNIQUE (c) INVISIBLE,
		UNIQUE (d DESC), UNIQUE (e)
	)`)
	if err != nil {
		t.Fatal(err)
	}
	table := stmt.(*CreateTableStmt)
	if !slices.Equal(table.KeyOrder, []string{"n:0", "n:1", "n:2", "n:3", "u:0"}) {
		t.Fatalf("unexpected key order %v", table.KeyOrder)
	}
	keys := table.NamedUniqueConstraints
	if len(keys) != 4 || len(table.UniqueConstraints) != 1 || !slices.Equal(table.UniqueConstraints[0], []string{"e"}) {
		t.Fatalf("unexpected keys %+v and %v", keys, table.UniqueConstraints)
	}
	for i, want := range []UniqueConstraintDef{
		{Columns: []string{"a"}, ColumnOptions: []string{"(3)"}},
		{Columns: []string{"b"}, Comment: "memo"},
		{Columns: []string{"c"}, Invisible: true},
		{Columns: []string{"d"}, ColumnOptions: []string{" DESC"}},
	} {
		got := keys[i]
		if got.Name != "" || !slices.Equal(got.Columns, want.Columns) || !slices.Equal(got.ColumnOptions, want.ColumnOptions) ||
			got.Comment != want.Comment || got.Invisible != want.Invisible {
			t.Errorf("key %d = %+v, want %+v", i, got, want)
		}
	}
}
