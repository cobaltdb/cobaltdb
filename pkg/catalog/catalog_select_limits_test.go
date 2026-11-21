package catalog

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestSelectRejectsInvalidLimitOffset(t *testing.T) {
	c := newCTEResourceTestCatalog(t)
	if _, err := c.ExecuteQuery("CREATE TABLE limit_guard (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := c.ExecuteQuery("INSERT INTO limit_guard VALUES (1)"); err != nil {
		t.Fatalf("insert row: %v", err)
	}

	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			// MySQL's grammar refuses a negative literal (1064).
			name:    "negative scalar limit",
			sql:     "SELECT 1 LIMIT -1",
			wantErr: "parse error",
		},
		{
			name:    "negative offset",
			sql:     "SELECT 1 LIMIT 1 OFFSET -1",
			wantErr: "parse error",
		},
		{
			name:    "fractional table limit",
			sql:     "SELECT * FROM limit_guard LIMIT 1.5",
			wantErr: "LIMIT must be a non-negative integer",
		},
		{
			name:    "fractional cte offset",
			sql:     "WITH one AS (SELECT 1 AS n) SELECT * FROM one LIMIT 1 OFFSET 0.5",
			wantErr: "OFFSET must be a non-negative integer",
		},
		{
			name:    "unresolved limit expression",
			sql:     "SELECT * FROM limit_guard LIMIT missing_column",
			wantErr: "LIMIT expression error",
		},
	}
	// A literal past 2^62 is capped by the parser, as MySQL accepts LIMIT
	// up to 2^64-1 ("all rows"); LIMIT + OFFSET stays in range.
	if _, err := c.ExecuteQuery(fmt.Sprintf("SELECT 1 LIMIT %d OFFSET 1", math.MaxInt)); err != nil {
		t.Fatalf("huge LIMIT literal: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.ExecuteQuery(tt.sql)
			if err == nil {
				t.Fatal("expected invalid LIMIT/OFFSET error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
			}
		})
	}
}

// Bound LIMIT/OFFSET values are not capped: their sum must stay in range.
func TestSelectBoundsCombinedOverflow(t *testing.T) {
	c := newCTEResourceTestCatalog(t)
	stmt := &query.SelectStmt{
		Columns: []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}},
		Limit:   &query.PlaceholderExpr{Index: 0},
		Offset:  &query.PlaceholderExpr{Index: 1},
	}
	err := validateSelectBounds(c, stmt, []interface{}{int64(math.MaxInt64), int64(1)})
	if err == nil || !strings.Contains(err.Error(), "LIMIT/OFFSET combined value too large") {
		t.Fatalf("err = %v", err)
	}
}
