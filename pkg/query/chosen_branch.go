package query

import (
	"math"
	"slices"
	"strconv"
	"strings"
)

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
	"SECOND": {0}, "MICROSECOND": {0}, "DATE_ADD": {0}, "DATE_SUB": {0}, "ADDDATE": {0},
	"SUBDATE": {0}, "TIME_TO_SEC": {0},
}

// hexConditionFunctions read their arguments as conditions, where a hex
// literal an IF or CASE chooses is its number (IF(0, 'x', 0x41) IS TRUE
// is 1, as is IF(0, 'x', 0x41) XOR 0).
var hexConditionFunctions = map[string]bool{"IS_TRUE": true, "IS_FALSE": true, "XOR": true}

// ChosenHexCondition is a WHERE condition that is an IF or CASE choosing
// a hex literal replaced by the literal (hexBranchOperand), which the
// condition reads as its number; changed is false for other conditions.
func ChosenHexCondition(ev Evaluator, e Expression) (Expression, bool, error) {
	return hexBranchOperand(ev, e)
}

// withChosenBranches is e with its date arguments that are IF or CASE
// expressions replaced by the branch they choose (their conditions
// evaluated here, once); changed is false when there is none.
func (e *FunctionCall) withChosenBranches(ev Evaluator) (*FunctionCall, bool, error) {
	up := strings.ToUpper(e.Name)
	var args []Expression
	if hexNumberFunctions[up] || hexConditionFunctions[up] || integerArgumentPositions[up] != nil {
		// ABS(IF(1, 0x41, 2)) is 65: the chosen hex literal's number, and
		// so is LEFT('abcdef', IF(1, 0x02, 9))'s length, 2.
		ints := integerArgumentPositions[up]
		for i, a := range e.Args {
			if !hexNumberFunctions[up] && !hexConditionFunctions[up] && !slices.Contains(ints, i) {
				continue
			}
			if c, ok := a.(*FunctionCall); ok && up == "INTDIV" && eltCall(c) {
				continue // DIV reads ELT's string (it has no decimal value): 0
			}
			x, changed, err := hexBranchOperand(ev, a)
			if err != nil {
				return nil, false, err
			}
			if !changed && (slices.Contains(ints, i) || up == "CHAR") && isChoice(a) && hasStringBranch(a) {
				// (Only integer parameters: CEIL(IF(1, -0.75, 'x')) reads
				// the string's double, -0.)
				// An IF/CASE typed a string reads its chosen number
				// branch as a number (Item_func_if::val_int):
				// CHAR(IF(NULL, '', 2.5)) is CHAR(3), not of '2.5'.
				b, err := chosenBranch(ev, a, 0)
				if err != nil {
					return nil, false, err
				}
				if n, ok := b.(*NumberLiteral); ok {
					x, changed = n, true
				}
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
	if up == "TIME" {
		positions = []int{0} // a NULLIF only: TIME's type follows its argument's
	}
	for _, i := range positions {
		if i >= len(e.Args) {
			continue
		}
		branch := e.Args[i]
		if up != "TIME" {
			b, err := chosenBranch(ev, e.Args[i], 0)
			if err != nil {
				return nil, false, err
			}
			branch = b
		} else if se, ok := ev.(StaticTemporalEvaluator); ok && isChoice(branch) {
			// A DATE branch is midnight (get_time of the chosen item):
			// TIME(CASE WHEN 1 THEN FROM_DAYS(2024) ELSE 'x' END) is
			// 00:00:00, not the time read from '0005-07-17'.
			b, err := chosenBranch(ev, branch, 0)
			if err != nil {
				return nil, false, err
			}
			if se.StaticTemporalType(b) == "DATE" {
				branch = b
			}
		}
		if n, ok, err := nullifIntegerBranch(ev, branch); err != nil {
			return nil, false, err
		} else if ok {
			branch = n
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

// nullifIntegerBranch is a NULLIF call x as MySQL's date and time
// functions read it: NULLIF is an integer function there
// (Item_bool_func's get_date_from_int reads its val_int), so
// CAST(NULLIF('2024-02-29', 'a') AS DATE) reads 2024, no date (NULL), and
// TIME(NULLIF('10:30:00', 'a')) reads 10, 00:00:10. A temporal first
// argument keeps its value (its number names the same date). ok is false
// for other expressions.
func nullifIntegerBranch(ev Evaluator, x Expression) (Expression, bool, error) {
	c, isCall := x.(*FunctionCall)
	if !isCall || !strings.EqualFold(c.Name, "NULLIF") || len(c.Args) != 2 {
		return x, false, nil
	}
	if se, ok := ev.(StaticTemporalEvaluator); ok && se.StaticTemporalType(c.Args[0]) != "" {
		return x, false, nil
	}
	v, err := c.Evaluate(ev)
	if err != nil {
		return nil, false, err
	}
	if v == nil {
		return &NullLiteral{}, true, nil
	}
	if f, isFloat := v.(float64); isFloat && ApproximateExpr(c.Args[0], ev) {
		if r := math.RoundToEven(f); r >= -(1<<63) && r < 1<<63 {
			v = int64(r)
		}
	}
	if s, ok := stringArgument(v); ok {
		noteIntegerTruncation(ev, s)
		v = leadingIntegerValue(s)
	}
	switch n := integerArgument(v).(type) {
	case int64:
		return &NumberLiteral{Value: float64(n), Raw: strconv.FormatInt(n, 10)}, true, nil
	case uint64:
		return &NumberLiteral{Value: float64(n), Raw: strconv.FormatUint(n, 10)}, true, nil
	}
	return x, false, nil
}

// hasNullifBranch reports a NULLIF call, or an IF or CASE with one among
// its branches.
func hasNullifBranch(x Expression, depth int) bool {
	if depth > 16 {
		return false
	}
	switch c := x.(type) {
	case *FunctionCall:
		up := strings.ToUpper(c.Name)
		if up == "NULLIF" {
			return len(c.Args) == 2
		}
		if (up != "IF" && up != "IIF") || len(c.Args) != 3 {
			return false
		}
		return hasNullifBranch(c.Args[1], depth+1) || hasNullifBranch(c.Args[2], depth+1)
	case *CaseExpr:
		for _, w := range c.Whens {
			if w != nil && hasNullifBranch(w.Result, depth+1) {
				return true
			}
		}
		return c.Else != nil && hasNullifBranch(c.Else, depth+1)
	}
	return false
}

// castBranchOperand is the operand a CAST reads, as MySQL reads an IF or
// CASE through the branch it chooses: a DECIMAL or DOUBLE cast takes a
// chosen hex literal's number (Item_func_if::val_real: CAST(IF(1, 0x41,
// 'x') AS DOUBLE) is 65, while SIGNED parses the string), and a DATE,
// DATETIME or TIME cast reads a chosen NULLIF as its integer. Conditions
// are evaluated once: the operand returned has their truth values.
func (e *CastExpr) castBranchOperand(ev Evaluator) (Expression, bool, error) {
	if e.Array || e.KeepJSON {
		return nil, false, nil
	}
	switch strings.ToUpper(e.TypeName) {
	case "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL":
		if !hasHexBranch(e.Expr, 0) && !hexNullIf(e.Expr) { // CAST(NULLIF(0x41, 'x') AS DOUBLE) is 65
			return nil, false, nil
		}
		return hexBranchOperand(ev, e.Expr)
	case "DATE", "DATETIME", "TIME", "TIMESTAMP":
		if !hasNullifBranch(e.Expr, 0) {
			return nil, false, nil
		}
		fixed, _, err := fixBranches(ev, e.Expr, 0)
		if err != nil {
			return nil, false, err
		}
		branch, err := chosenBranch(ev, fixed, 0)
		if err != nil {
			return nil, false, err
		}
		if n, ok, err := nullifIntegerBranch(ev, branch); err != nil || ok {
			return n, ok, err
		}
		return fixed, fixed != e.Expr, nil
	}
	return nil, false, nil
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
	if isBitOperator(e.Operator) {
		return e.withChosenBitBranches(ev)
	}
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
	if isArithmeticOperator(e.Operator) {
		l, r = chosenHexAsDouble(l, lc), chosenHexAsDouble(r, rc)
	}
	be := *e
	be.Left, be.Right = l, r
	return &be, true, nil
}

// chosenHexAsDouble is the hex literal an IF or CASE chose (changed) as
// the DOUBLE arithmetic reads it: the IF is a string, so IF(1, 0x41, 2)
// - 100 is the DOUBLE -35, not BIGINT UNSIGNED's 1690.
func chosenHexAsDouble(x Expression, changed bool) Expression {
	h, ok := IsHexLiteral(x)
	if !changed || !ok {
		return x
	}
	var f float64
	switch v := h.HexNumber().(type) {
	case int64:
		f = float64(v)
	case float64:
		f = v
	default:
		return x
	}
	return &NumberLiteral{Value: f, Raw: strconv.FormatFloat(f, 'e', -1, 64)}
}

// withChosenBitBranches is e with an IF or CASE operand replaced by the
// branch it chooses: a bit operator reads IF/CASE by MySQL's val_int,
// which is the chosen branch's (IF(1, -0.75, 'x') << 0 reads -0.75 as -1,
// 18446744073709551615, where the IF's string value '-0.75' reads 0).
func (e *BinaryExpr) withChosenBitBranches(ev Evaluator) (*BinaryExpr, bool, error) {
	if bitOpBytewise(ev, e) {
		// A bytewise operator reads an IF or CASE by its string value:
		// IF(1, 0x41, 2) << 1 is 0x82 and IF(0, 0x41, 2) << 1 0x64, the
		// shifted '2'.
		l, lc := branchAsBinary(e.Left)
		r, rc := branchAsBinary(e.Right)
		if !lc && !rc {
			return e, false, nil
		}
		be := *e
		be.Left, be.Right = l, r
		return &be, true, nil
	}
	l, lc, err := bitBranchOperand(ev, e.Left)
	if err != nil {
		return nil, false, err
	}
	r, rc := e.Right, false
	if _, null := l.(*NullLiteral); !null {
		// A NULL left operand ends the operator before its right one
		// (BinaryExpr.Evaluate), so the right's conditions are not read.
		if r, rc, err = bitBranchOperand(ev, e.Right); err != nil {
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

// bitOpBytewise reports a bit operator MySQL runs on binary strings for
// its operands' types: a shift of a binary string, & | ^ of two of which
// one is no hex or bit literal (binaryStringBitOp then checks the values).
func bitOpBytewise(ev Evaluator, e *BinaryExpr) bool {
	be, ok := ev.(BinaryStringEvaluator)
	if !ok {
		return false
	}
	_, lhex := IsHexLiteral(e.Left)
	_, rhex := IsHexLiteral(e.Right)
	switch e.Operator {
	case TokenShiftLeft, TokenShiftRight:
		return !lhex && be.IsBinaryString(e.Left)
	case TokenBitAnd, TokenBitOr, TokenBitXor:
		return (!lhex || !rhex) && be.IsBinaryString(e.Left) && be.IsBinaryString(e.Right)
	}
	return false
}

// branchAsBinary is an IF or CASE x as CAST(x AS BINARY), so a number
// it chooses is read as its text's bytes; changed is false otherwise.
func branchAsBinary(x Expression) (Expression, bool) {
	switch c := x.(type) {
	case *FunctionCall:
		if up := strings.ToUpper(c.Name); (up != "IF" && up != "IIF") || len(c.Args) != 3 {
			return x, false
		}
	case *CaseExpr:
	default:
		return x, false
	}
	return &CastExpr{Expr: x, TypeName: "BINARY"}, true
}

// bitBranchOperand is the branch an IF or CASE x chooses (its conditions
// evaluated once); changed is false for other expressions.
func bitBranchOperand(ev Evaluator, x Expression) (Expression, bool, error) {
	switch c := x.(type) {
	case *FunctionCall:
		if strings.EqualFold(c.Name, "NULLIF") {
			return hexBranchOperand(ev, x) // NULLIF(0x41, 0x42) | 0 is 65
		}
		if up := strings.ToUpper(c.Name); (up != "IF" && up != "IIF") || len(c.Args) != 3 {
			return x, false, nil
		}
	case *CaseExpr:
	default:
		return x, false, nil
	}
	if be, ok := ev.(BinaryStringEvaluator); ok && be.IsBinaryString(x) {
		// A binary string works bytewise (binaryStringBitOp), unless it
		// chooses a hex literal, which is its number.
		return hexBranchOperand(ev, x)
	}
	branch, err := chosenBranch(ev, x, 0)
	if err != nil {
		return nil, false, err
	}
	return branch, true, nil
}

// hexBranchOperand is the hex literal an IF or CASE x with a hex literal
// branch chooses, or x with its conditions fixed when it chooses another
// branch; changed is false for other expressions and for an x whose
// conditions are already literals and that chooses no hex literal.
func hexBranchOperand(ev Evaluator, x Expression) (Expression, bool, error) {
	if hexNullIf(x) {
		// NULLIF returns its first argument as it is: NULLIF(0x41, 'x')
		// + 0 is 65, as MySQL reads args[0] by the context, and so is
		// NULLIF(IF(1, 0x41, 2), 12) + 0. The first argument's
		// conditions are fixed first, so they run once.
		c := x.(*FunctionCall)
		first := c.Args[0]
		if _, hex := IsHexLiteral(first); !hex {
			op, _, err := hexBranchOperand(ev, first)
			if err != nil {
				return nil, false, err
			}
			first = op
		}
		fc := *c
		fc.Args = []Expression{first, c.Args[1]}
		v, err := fc.Evaluate(ev)
		if err != nil {
			return nil, false, err
		}
		if v == nil {
			return &NullLiteral{}, true, nil
		}
		return first, true, nil
	}
	if c, ok := x.(*FunctionCall); ok && eltCall(c) {
		if !hasHexBranch(x, 0) {
			return x, false, nil
		}
		// ELT reads the string it chooses by the context (val_int of
		// args[n]): ELT(1, 0x41) + 0 is 65. The index is read once here.
		nv, err := c.Args[0].Evaluate(ev)
		if err != nil {
			return nil, false, err
		}
		vals := []interface{}{nv}
		integerArguments("ELT", c.Args[:1], vals, ev, true)
		n, isInt := vals[0].(int64)
		if !isInt || n < 1 || n >= int64(len(c.Args)) {
			return &NullLiteral{}, true, nil
		}
		chosen := c.Args[n]
		if isHexBranch(chosen, 0) {
			if op, _, err := hexBranchOperand(ev, chosen); err != nil || op != nil {
				return op, true, err
			}
		}
		return chosen, true, nil
	}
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
		if hexNullIf(branch) {
			return hexBranchOperand(ev, branch)
		}
		if c, ok := branch.(*FunctionCall); ok && eltCall(c) && hasHexBranch(c, 0) {
			return hexBranchOperand(ev, branch) // IF(1, ELT(1, 0x41), 2) + 0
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
		if eltCall(c) {
			for _, a := range c.Args[1:] {
				if isHexBranch(a, depth) {
					return true
				}
			}
			return false
		}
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
	if hexNullIf(b) {
		return true
	}
	return hasHexBranch(b, depth+1)
}

// hexNullIf reports NULLIF of a hex or bit literal, which is the
// literal's number where its context reads one, or of an IF, CASE or
// NULLIF that may give one.
func hexNullIf(x Expression) bool {
	return hexNullIfAt(x, 0)
}

func hexNullIfAt(x Expression, depth int) bool {
	c, ok := x.(*FunctionCall)
	if !ok || depth > 16 || !strings.EqualFold(c.Name, "NULLIF") || len(c.Args) != 2 {
		return false
	}
	if _, hex := IsHexLiteral(c.Args[0]); hex {
		return true
	}
	return hasHexBranch(c.Args[0], depth+1) || hexNullIfAt(c.Args[0], depth+1)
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

// eltCall reports ELT(n, str, ...), which returns the string it chooses.
func eltCall(c *FunctionCall) bool {
	return strings.EqualFold(c.Name, "ELT") && len(c.Args) >= 2
}

// isChoice reports an IF or CASE expression.
func isChoice(x Expression) bool {
	switch c := x.(type) {
	case *CaseExpr:
		return true
	case *FunctionCall:
		return strings.EqualFold(c.Name, "IF") && len(c.Args) == 3
	}
	return false
}

// HexValued reports a hex or bit literal, or an IF/CASE that may choose
// one: numeric aggregates read its number (SUM(0x41) adds 65).
func HexValued(x Expression) bool {
	return isHexBranch(x, 0)
}

// hasStringBranch reports an IF or CASE with a string literal among its
// results, which makes its value a string.
func hasStringBranch(x Expression) bool {
	var results []Expression
	switch c := x.(type) {
	case *FunctionCall:
		if len(c.Args) == 3 {
			results = c.Args[1:]
		}
	case *CaseExpr:
		for _, w := range c.Whens {
			if w != nil {
				results = append(results, w.Result)
			}
		}
		results = append(results, c.Else)
	}
	for _, r := range results {
		if sl, ok := r.(*StringLiteral); ok && !sl.Hex {
			return true
		}
	}
	return false
}
