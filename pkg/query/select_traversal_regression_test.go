package query

import "testing"

func TestSelectTraversalRegression(t *testing.T) {
	x := &PlaceholderExpr{}
	sub := &SelectStmt{Where: x}
	tests := map[string]*SelectStmt{
		"membership": {Where: &InExpr{Subquery: sub}},
		"derived":    {From: &TableRef{Subquery: sub}},
		"join group": {Joins: []*JoinClause{{Table: &TableRef{JoinGroup: sub}}}},
		"union":      {From: &TableRef{SubqueryStmt: &UnionStmt{Left: &SelectStmt{}, Right: sub}}},
		"cte":        {From: &TableRef{SubqueryStmt: &SelectStmtWithCTE{CTEs: []*CTEDef{{Query: sub}}, Select: &SelectStmt{}}}},
		"document":   {From: &TableRef{JSONTable: &JSONTable{Expr: x}}},
		"snapshot":   {AsOf: &TemporalExpr{Timestamp: x}},
		"wait":       {Locking: &SelectLockingClause{WaitValue: x}},
	}
	for name, s := range tests {
		v := &collectExprVisitor{visitCountVisitor{counts: map[string]int{}}}
		WalkSelectStmt(s, v, nil)
		if n := v.counts["Placeholder"]; n != 1 {
			t.Errorf("%s visited %d parameters, want 1", name, n)
		}
	}
	for _, e := range []Expression{&IntervalExpr{Value: x}, &UserVarAssign{Value: x}, &JSONContainsExpr{Value: x}, &MatchExpr{Pattern: x}, &WindowExpr{Frame: &WindowFrame{End: &WindowFrameBound{Param: x}}}} {
		v := &collectExprVisitor{visitCountVisitor{counts: map[string]int{}}}
		Walk(e, v, nil)
		count := 0
		EachBlockNode(e, func(node Expression) bool {
			if node == x {
				count++
			}
			return true
		})
		if count != 1 || v.counts["Placeholder"] != 1 {
			t.Errorf("%T missed parameter, block visits %d, visitor %v", e, count, v.counts)
		}
	}
	w := &WindowExpr{Function: "ROW_NUMBER"}
	if !ExprContainsWindow(&UserVarAssign{Value: w}) || !ExprContainsWindow(&RowExpr{Items: []Expression{w}}) {
		t.Error("nested window missed")
	}
}

func TestSelectCacheRegression(t *testing.T) {
	for _, name := range []string{"RANDOM_BYTES", "last_insert_id", "ROW_COUNT", "FOUND_ROWS", "SLEEP", "CONNECTION_ID", "GET_LOCK", "IS_FREE_LOCK", "DATABASE"} {
		if IsCacheableQuery(&SelectStmt{From: &TableRef{Name: "t"}, Columns: []Expression{&FunctionCall{Name: name}}}) {
			t.Errorf("%s cacheable", name)
		}
	}
	x := &FunctionCall{Name: "RAND"}
	for _, e := range []Expression{&JSONPathExpr{Column: x}, &JSONContainsExpr{Value: x}, &MatchExpr{Pattern: x}, &IntervalExpr{Value: x}, &UserVarAssign{Value: x}} {
		if !HasNonDeterministicFunction(e) {
			t.Errorf("%T hides RAND", e)
		}
	}
	a, b, c := &SelectStmt{From: &TableRef{Name: "a"}}, &SelectStmt{From: &TableRef{Name: "b"}}, &SelectStmt{From: &TableRef{Name: "c"}}
	left := &UnionStmt{Op: SetOpExcept, Left: &UnionStmt{Op: SetOpExcept, Left: a, Right: b}, Right: c}
	right := &UnionStmt{Op: SetOpExcept, Left: a, Right: &UnionStmt{Op: SetOpExcept, Left: b, Right: c}}
	if statementToCacheKey(left) == statementToCacheKey(right) {
		t.Error("EXCEPT association lost")
	}
	left.OrderBy = []*OrderByExpr{{Expr: x}}
	for _, s := range []*SelectStmt{{From: &TableRef{SubqueryStmt: left}}, {From: &TableRef{JSONTable: &JSONTable{Expr: x}}}, {AsOf: &TemporalExpr{Timestamp: x}}} {
		if !ContainsNonDeterministicFunctions(s) {
			t.Errorf("RAND missed in %+v", s)
		}
	}
	for _, s := range []*SelectStmt{{CalcFoundRows: true}, {Outfile: &OutfileClause{}}, {Into: []string{"@a"}}} {
		s.From = a.From
		if IsCacheableQuery(s) {
			t.Errorf("side effects cacheable in %+v", s)
		}
	}
	for _, pair := range [][2]string{
		{"SELECT * FROM a, b RIGHT JOIN c ON b.id=c.id", "SELECT * FROM a CROSS JOIN b RIGHT JOIN c ON b.id=c.id"},
		{"SELECT * FROM a FORCE INDEX (ix) LIMIT 1", "SELECT * FROM a LIMIT 1"},
		{"SELECT * FROM a JOIN LATERAL (SELECT 1) b ON 1", "SELECT * FROM a JOIN (SELECT 1) b ON 1"},
		{"SELECT * FROM (SELECT 1 UNION SELECT 2 LIMIT 1) t", "SELECT * FROM (SELECT 1 UNION (SELECT 2 LIMIT 1)) t"},
	} {
		key := func(input string) string {
			s, err := Parse(input)
			if err != nil {
				t.Fatal(input, err)
			}
			return QueryToSQL(s.(*SelectStmt))
		}
		if k := key(pair[0]); k == key(pair[1]) && !ContainsUncacheableExpr(k) {
			t.Errorf("%q share %q", pair, k)
		}
	}
}
