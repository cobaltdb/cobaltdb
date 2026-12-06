package query

import "fmt"

// OuterRef is a column reference bound to an enclosing query when the
// statement is prepared, not by name where it stands: Expr reads that
// query's sources (the catalog binds a correlated subquery's unqualified
// USING/NATURAL-merged name to the merged column this way when a source
// between them reuses the merged column's table alias, which would capture
// a qualified reference). Name is the column name as written. Scope rules
// by name do not apply to it: only the enclosing query's row resolves it,
// and evaluating it unresolved is an error.
type OuterRef struct {
	Expr Expression
	Name string
}

func (e *OuterRef) nodeType() string { return "OuterRef" }
func (e *OuterRef) expressionNode()  {}
func (e *OuterRef) Evaluate(Evaluator) (interface{}, error) {
	return nil, fmt.Errorf("column not found: %s (unresolved outer reference)", e.Name)
}

// AcceptVisitor returns the node itself: its expression belongs to another
// query's scope.
func (e *OuterRef) AcceptVisitor(ExpressionVisitor, interface{}) interface{} { return e }
