package query

import (
	"strings"
	"testing"
)

// An OuterRef is a leaf bound to an enclosing query: copies keep its
// binding, visitors do not enter it, and evaluating it unresolved fails
// instead of reading the name in the scope where it stands.
func TestOuterRefIsAnOpaqueBinding(t *testing.T) {
	r := &OuterRef{Expr: &QualifiedIdentifier{Table: "a", Column: "id"}, Name: "id"}
	cp, ok := CloneExpression(r).(*OuterRef)
	if !ok || cp == r || cp.Name != "id" {
		t.Fatalf("clone = %#v", CloneExpression(r))
	}
	if q, ok := cp.Expr.(*QualifiedIdentifier); !ok || q == r.Expr || q.Table != "a" || q.Column != "id" {
		t.Fatalf("clone expression = %#v", cp.Expr)
	}
	if got := r.AcceptVisitor(nil, nil); got != r {
		t.Fatalf("AcceptVisitor = %#v", got)
	}
	if v, err := r.Evaluate(nil); err == nil || v != nil || !strings.Contains(err.Error(), "column not found: id") {
		t.Fatalf("Evaluate = %v, %v", v, err)
	}
	if r.nodeType() != "OuterRef" {
		t.Fatal(r.nodeType())
	}
	r.expressionNode()
}
