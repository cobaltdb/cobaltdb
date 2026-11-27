package integration

import (
	"context"
	"testing"
)

// TestInformationSchemaExpressionEscaping pins MySQL 8.4: GENERATION_
// EXPRESSION, CHECK_CLAUSE, STATISTICS.EXPRESSION and SHOW INDEX list an
// expression with its backslashes doubled and quotes backslash-escaped;
// CHECK_CLAUSE and index expressions were not escaped, and
// GENERATION_EXPRESSION escaped only the quotes. SHOW CREATE TABLE keeps
// the expression as written.
func TestInformationSchemaExpressionEscaping(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, `CREATE TABLE gx (id INT PRIMARY KEY, s VARCHAR(10), g VARCHAR(20) AS (CONCAT(s, 'it''s', '\\x')), CONSTRAINT ck CHECK (s <> 'a''b'), KEY k ((CONCAT(s, 'it''s'))))`)
	cases := []struct{ q, want string }{
		{"SELECT GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_NAME = 'gx' AND COLUMN_NAME = 'g'",
			`concat(` + "`s`" + `,_utf8mb4\'it\\\'s\',_utf8mb4\'\\\\x\')`},
		{"SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_NAME = 'ck'",
			"(`s` <> _utf8mb4\\'a\\\\\\'b\\')"},
		{"SELECT EXPRESSION FROM information_schema.STATISTICS WHERE TABLE_NAME = 'gx' AND EXPRESSION IS NOT NULL",
			"concat(`s`,_utf8mb4\\'it\\\\\\'s\\')"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
