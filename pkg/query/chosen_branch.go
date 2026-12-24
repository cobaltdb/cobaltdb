package query

import "strings"

// MySQL's IF and CASE read a date or time through the branch they choose
// (Item_func_if::get_date, Item_func_case::get_time): LAST_DAY(IF(1, 1e3,
// ' 5 ')) reads 1e3 as the date number 1000 (2000-10-31), not the IF's
// string value '1000', and QUARTER(CASE WHEN 1 THEN FALSE ELSE 'x' END)
// reads FALSE as the zero date (0). IFNULL and COALESCE convert through
// their string value instead.

// chosenBranchDateArgs lists the date and time arguments of the
// functions whose result does not depend on the argument's type.
var chosenBranchDateArgs = map[string][]int{
	"DATE": {0}, "YEAR": {0}, "MONTH": {0}, "DAY": {0}, "DAYOFMONTH": {0},
	"DAYOFWEEK": {0}, "DAYOFYEAR": {0}, "WEEKDAY": {0}, "WEEK": {0},
	"WEEKOFYEAR": {0}, "YEARWEEK": {0}, "QUARTER": {0}, "MONTHNAME": {0},
	"DAYNAME": {0}, "LAST_DAY": {0}, "TO_DAYS": {0}, "TO_SECONDS": {0},
	"DATE_FORMAT": {0}, "DATEDIFF": {0, 1}, "HOUR": {0}, "MINUTE": {0},
	"SECOND": {0}, "MICROSECOND": {0},
}

// withChosenBranches is e with its date arguments that are IF or CASE
// expressions replaced by the branch they choose (their conditions
// evaluated here, once); changed is false when there is none.
func (e *FunctionCall) withChosenBranches(ev Evaluator) (*FunctionCall, bool, error) {
	up := strings.ToUpper(e.Name)
	var args []Expression
	if hexNumberFunctions[up] {
		// ABS(IF(1, 0x41, 2)) is 65: the chosen hex literal's number.
		for i, a := range e.Args {
			x, changed, err := hexBranchOperand(ev, a)
			if err != nil {
				return nil, false, err
			}
			if changed {
				if args == nil {
					args = append([]Expression(nil), e.Args...)
				}
				args[i] = x
			}
		}
	}
	positions := chosenBranchDateArgs[up]
	for _, i := range positions {
		if i >= len(e.Args) {
			continue
		}
		branch, err := chosenBranch(ev, e.Args[i], 0)
		if err != nil {
			return nil, false, err
		}
		if branch == e.Args[i] || args != nil && branch == args[i] {
			continue
		}
		if args == nil {
			args = append([]Expression(nil), e.Args...)
		}
		args[i] = branch
	}
	if args == nil {
		return e, false, nil
	}
	fc := *e
	fc.Args = args
	return &fc, true, nil
}

// chosenBranch is the expression an IF or CASE expression x takes its
// value from, x itself for other expressions.
func chosenBranch(ev Evaluator, x Expression, depth int) (Expression, error) {
	if depth > 32 {
		return x, nil
	}
	switch c := x.(type) {
	case *FunctionCall:
		if up := strings.ToUpper(c.Name); (up != "IF" && up != "IIF") || len(c.Args) != 3 {
			return x, nil
		}
		cond, err := evalConditionOperand(ev, c.Args[0])
		if err != nil {
			return nil, err
		}
		if evalConditionTruthy(ev, cond) {
			return chosenBranch(ev, c.Args[1], depth+1)
		}
		return chosenBranch(ev, c.Args[2], depth+1)
	case *CaseExpr:
		branch, err := c.chosenResult(ev)
		if err != nil {
			return nil, err
		}
		return chosenBranch(ev, branch, depth+1)
	}
	return x, nil
}

// chosenResult is the result expression CASE takes, a NULL literal when
// no branch matches and there is no ELSE (as CaseExpr.Evaluate chooses).
func (e *CaseExpr) chosenResult(ev Evaluator) (Expression, error) {
	if e.Expr != nil {
		baseVal, err := e.Expr.Evaluate(ev)
		if err != nil {
			return nil, err
		}
		for _, w := range e.Whens {
			condVal, err := w.Condition.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			matched := false
			switch cv := condVal.(type) {
			case nil:
			case bool:
				matched = cv
			default:
				if baseVal != nil {
					m, err := ev.EvalBinaryExpr(baseVal, condVal, TokenEq)
					if err != nil {
						return nil, err
					}
					b, ok := m.(bool)
					matched = ok && b
				}
			}
			if matched {
				return w.Result, nil
			}
		}
	} else {
		for _, w := range e.Whens {
			cond, err := evalConditionOperand(ev, w.Condition)
			if err != nil {
				return nil, err
			}
			if evalConditionTruthy(ev, cond) {
				return w.Result, nil
			}
		}
	}
	if e.Else != nil {
		return e.Else, nil
	}
	return &NullLiteral{}, nil
}

// An IF or CASE that chooses a hex literal is that literal's number in a
// number context, as MySQL reads it through the branch's val_int:
// IF(1, 0x41, '') + 0 is 65, NOT IF(1, 0x41, '') 0, while CONCAT of it
// is 'A'. Operators replace such an operand by the literal (other
// choices by a copy whose conditions are the literals they evaluated to,
// so no condition runs twice).

// withHexBranches is e with its operands replaced as hexBranchOperand
// does (only the left one of AND/OR, whose right one may not run).
func (e *BinaryExpr) withHexBranches(ev Evaluator) (*BinaryExpr, bool, error) {
	l, lc, err := hexBranchOperand(ev, e.Left)
	if err != nil {
		return nil, false, err
	}
	r, rc := e.Right, false
	if e.Operator != TokenAnd && e.Operator != TokenOr {
		if r, rc, err = hexBranchOperand(ev, e.Right); err != nil {
			return nil, false, err
		}
	}
	if !lc && !rc {
		return e, false, nil
	}
	be := *e
	be.Left, be.Right = l, r
	return &be, true, nil
}

// hexBranchOperand is the hex literal an IF or CASE x with a hex literal
// branch chooses, or x with its conditions fixed when it chooses another
// branch; changed is false for other expressions and for an x whose
// conditions are already literals and that chooses no hex literal.
func hexBranchOperand(ev Evaluator, x Expression) (Expression, bool, error) {
	if !hasHexBranch(x, 0) {
		return x, false, nil
	}
	fixed, literal, err := fixBranches(ev, x, 0)
	if err != nil {
		return nil, false, err
	}
	if branch, err := chosenBranch(ev, fixed, 0); err == nil {
		if _, hex := IsHexLiteral(branch); hex {
			return branch, true, nil
		}
	}
	if literal {
		return x, false, nil
	}
	return fixed, true, nil
}

// hasHexBranch reports an IF or CASE with a hex or bit literal among
// its branches, nested ones included.
func hasHexBranch(x Expression, depth int) bool {
	if depth > 16 {
		return false
	}
	switch c := x.(type) {
	case *FunctionCall:
		if up := strings.ToUpper(c.Name); (up != "IF" && up != "IIF") || len(c.Args) != 3 {
			return false
		}
		return isHexBranch(c.Args[1], depth) || isHexBranch(c.Args[2], depth)
	case *CaseExpr:
		for _, w := range c.Whens {
			if w != nil && isHexBranch(w.Result, depth) {
				return true
			}
		}
		return c.Else != nil && isHexBranch(c.Else, depth)
	}
	return false
}

func isHexBranch(b Expression, depth int) bool {
	if _, ok := IsHexLiteral(b); ok {
		return true // bit literals too: IF(1, b'101', 2) + 0 is 5
	}
	return hasHexBranch(b, depth+1)
}

// fixBranches is x (an IF or CASE) with the conditions on its chosen path
// replaced by the truth values they evaluate to; literal reports that
// they all were literals already.
func fixBranches(ev Evaluator, x Expression, depth int) (Expression, bool, error) {
	if depth > 32 {
		return x, true, nil
	}
	switch c := x.(type) {
	case *FunctionCall:
		if up := strings.ToUpper(c.Name); (up != "IF" && up != "IIF") || len(c.Args) != 3 {
			return x, true, nil
		}
		_, literal := c.Args[0].(*BooleanLiteral)
		cond, err := evalConditionOperand(ev, c.Args[0])
		if err != nil {
			return nil, false, err
		}
		truth := evalConditionTruthy(ev, cond)
		i := 2
		if truth {
			i = 1
		}
		branch, lit, err := fixBranches(ev, c.Args[i], depth+1)
		if err != nil {
			return nil, false, err
		}
		if literal && lit {
			return x, true, nil
		}
		fc := *c
		fc.Args = append([]Expression(nil), c.Args...)
		fc.Args[0] = &BooleanLiteral{Value: truth}
		fc.Args[i] = branch
		return &fc, false, nil
	case *CaseExpr:
		literal := c.Expr == nil
		for _, w := range c.Whens {
			if _, ok := w.Condition.(*BooleanLiteral); !ok {
				literal = false
			}
		}
		chosen, err := c.chosenResult(ev)
		if err != nil {
			return nil, false, err
		}
		branch, lit, err := fixBranches(ev, chosen, depth+1)
		if err != nil {
			return nil, false, err
		}
		if literal && lit {
			return x, true, nil
		}
		ce := *c
		ce.Expr = nil
		ce.Whens = make([]*WhenClause, len(c.Whens))
		found := false
		for i, w := range c.Whens {
			hit := !found && w.Result == chosen
			found = found || hit
			result := w.Result
			if hit {
				result = branch
			}
			ce.Whens[i] = &WhenClause{Condition: &BooleanLiteral{Value: hit}, Result: result}
		}
		if !found && c.Else != nil && c.Else == chosen {
			ce.Else = branch
		}
		return &ce, false, nil
	}
	return x, true, nil
}
