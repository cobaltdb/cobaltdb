package optimizer

import (
	"testing"
)

func TestOptimizeSkipsCloneForNonReorderableJoins(t *testing.T) {
	o := New(nil, nil)

	for _, sql := range []string{
		"SELECT * FROM a INNER JOIN b ON a.id = b.a_id",
		"SELECT * FROM a LEFT JOIN b ON a.id = b.a_id LEFT JOIN c ON b.id = c.b_id",
		"SELECT * FROM a INNER JOIN b ON a.id = b.a_id LEFT JOIN c ON b.id = c.b_id INNER JOIN d ON c.id = d.c_id",
	} {
		stmt := mustParseSelect(t, sql)
		got, err := o.Optimize(stmt)
		if err != nil {
			t.Fatalf("Optimize(%q): %v", sql, err)
		}
		if got != stmt {
			t.Errorf("Optimize(%q) unnecessarily deep-cloned AST when no inner-join run of >= 2 exists", sql)
		}
	}
}
