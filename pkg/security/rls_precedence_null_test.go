package security

import (
	"context"
	"strings"
	"testing"
)

func TestRLSOperatorPrecedenceSQLStandard(t *testing.T) {
	m := NewManager()
	ctx := context.Background()

	// SQL precedence: AND binds tighter than OR.
	// `a = 1 AND b = 2 OR c = 3` MUST evaluate as `(a = 1 AND b = 2) OR (c = 3)`.
	// For row {a: 0, b: 0, c: 3}, the old inverted precedence evaluated `0 AND (0 OR 3) == false`.
	expr, err := m.parseExpression("a = 1 AND b = 2 OR c = 3")
	if err != nil {
		t.Fatalf("parseExpression: %v", err)
	}
	if ok, err := expr(ctx, map[string]interface{}{"a": 0, "b": 0, "c": 3}); err != nil || !ok {
		t.Fatalf("a=0,b=0,c=3: got (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := expr(ctx, map[string]interface{}{"a": 1, "b": 0, "c": 0}); err != nil || ok {
		t.Fatalf("a=1,b=0,c=0: got (%v, %v), want (false, nil)", ok, err)
	}

	// SQL precedence: NOT binds tighter than AND.
	// `NOT a = 1 AND b = 2` MUST evaluate as `(NOT (a = 1)) AND (b = 2)`.
	// For row {a: 1, b: 0}, the old parser evaluated `NOT (1 AND 0) == true` (fail-open!).
	notExpr, err := m.parseExpression("NOT a = 1 AND b = 2")
	if err != nil {
		t.Fatalf("parseExpression NOT: %v", err)
	}
	if ok, err := notExpr(ctx, map[string]interface{}{"a": 1, "b": 0}); err != nil || ok {
		t.Fatalf("NOT a=1 AND b=2 for {a:1,b:0}: got (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := notExpr(ctx, map[string]interface{}{"a": 0, "b": 2}); err != nil || !ok {
		t.Fatalf("NOT a=1 AND b=2 for {a:0,b:2}: got (%v, %v), want (true, nil)", ok, err)
	}

	// Explicit parentheses around NOT still work: `NOT (a = 1 AND b = 2)`.
	notParen, err := m.parseExpression("NOT (a = 1 AND b = 2)")
	if err != nil {
		t.Fatalf("parseExpression NOT paren: %v", err)
	}
	if ok, err := notParen(ctx, map[string]interface{}{"a": 1, "b": 0}); err != nil || !ok {
		t.Fatalf("NOT (a=1 AND b=2) for {a:1,b:0}: got (%v, %v), want (true, nil)", ok, err)
	}
}

func TestRLSNullSemanticsFailClosed(t *testing.T) {
	m := NewManager()
	ctx := context.Background()
	nullRow := map[string]interface{}{"tenant": nil, "role": nil}

	for _, exprStr := range []string{
		"tenant = 'acme'",
		"tenant != 'acme'",
		"tenant <> 'acme'",
		"tenant = role",
		"tenant IN ('acme', 'beta')",
		"tenant NOT IN ('acme', 'beta')",
		"tenant LIKE 'ac%'",
		"tenant NOT LIKE 'ac%'",
	} {
		expr, err := m.parseExpression(exprStr)
		if err != nil {
			t.Fatalf("parseExpression(%q): %v", exprStr, err)
		}
		if ok, err := expr(ctx, nullRow); err != nil || ok {
			t.Errorf("%q on NULL row: got (%v, %v), want (false, nil)", exprStr, ok, err)
		}
	}

	// Explicit IS NULL still matches NULL rows.
	isNull, err := m.parseExpression("tenant IS NULL")
	if err != nil {
		t.Fatalf("parseExpression IS NULL: %v", err)
	}
	if ok, err := isNull(ctx, nullRow); err != nil || !ok {
		t.Fatalf("tenant IS NULL on NULL row: got (%v, %v), want (true, nil)", ok, err)
	}
}

func TestRLSParseValueListNoPanicAndDepthLimit(t *testing.T) {
	// Lone quote must never panic.
	vals := parseValueList("', \"a,b\", 'c'")
	if len(vals) == 0 {
		t.Fatal("expected parsed values")
	}
	vals2 := parseValueList("'a,b', 'c'")
	if len(vals2) != 2 || vals2[0] != "a,b" || vals2[1] != "c" {
		t.Fatalf("parseValueList quoted comma = %q, want [a,b c]", vals2)
	}

	// Deeply nested parens must fail cleanly with ErrInvalidExpression rather than overflowing stack.
	m := NewManager()
	deep := strings.Repeat("(", 100) + "a = 1" + strings.Repeat(")", 100)
	if _, err := m.parseExpression(deep); err == nil {
		t.Fatal("expected error for expression exceeding maxRLSExprDepth")
	}
}
