package catalog

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// validateDeclaredType refuses the column types MySQL refuses at CREATE
// or ALTER TABLE, with MySQL's errors: CHAR/BINARY longer than 255 (1074),
// DECIMAL precision above 65 (1426), a scale above 30 (1425) and a scale
// larger than the precision (1427). They were accepted and stored.
func validateDeclaredType(col *query.ColumnDef) error {
	if col == nil || col.SQLType == "" {
		return nil
	}
	t := strings.ToUpper(strings.TrimSpace(col.SQLType))
	base, args := t, ""
	if i := strings.IndexByte(t, '('); i >= 0 {
		base = strings.TrimSpace(t[:i])
		if j := strings.IndexByte(t[i:], ')'); j > 0 {
			args = t[i+1 : i+j]
		}
	}
	if args == "" {
		return nil
	}
	parts := strings.Split(args, ",")
	num := func(i int) (int64, bool) {
		if i >= len(parts) {
			return 0, false
		}
		n, err := strconv.ParseInt(strings.TrimSpace(parts[i]), 10, 64)
		return n, err == nil
	}
	switch base {
	case "CHAR", "BINARY", "NCHAR", "CHARACTER":
		if n, ok := num(0); ok && n > 255 {
			return fmt.Errorf("Column length too big for column '%s' (max = 255); use BLOB or TEXT instead", col.Name) //nolint:staticcheck // MySQL's message (1074)
		}
	case "DECIMAL", "NUMERIC", "DEC", "FIXED", "FLOAT", "DOUBLE", "REAL", "DOUBLE PRECISION":
		m, okM := num(0)
		d, okD := num(1)
		decimal := base == "DECIMAL" || base == "NUMERIC" || base == "DEC" || base == "FIXED"
		if decimal && okM && m > 65 {
			return fmt.Errorf("Too-big precision %d specified for '%s'. Maximum is 65.", m, col.Name) //nolint:staticcheck // MySQL's message (1426)
		}
		if okD && d > 30 {
			return fmt.Errorf("Too big scale %d specified for column '%s'. Maximum is 30.", d, col.Name) //nolint:staticcheck // MySQL's message (1425)
		}
		if okM && okD && m < d {
			return fmt.Errorf("For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '%s').", col.Name) //nolint:staticcheck // MySQL's message (1427)
		}
	}
	return nil
}

// validateColumnDefault refuses a literal DEFAULT the column cannot hold,
// as MySQL does (1067 "Invalid default value"): DATE
// DEFAULT '1962-03-32', INT DEFAULT 'abc', VARCHAR(3) DEFAULT 'abcd', an
// ENUM default outside its members. Expression defaults are evaluated per
// row, and zero dates stay allowed (WordPress-era schemas declare them and
// the engine accepts them). MySQL refuses these in non-strict sessions too.
func validateColumnDefault(col *ColumnDef) error {
	if col == nil || col.defaultExpr == nil {
		return nil
	}
	if _, null := col.defaultExpr.(*query.NullLiteral); null && col.NotNull && !col.AutoIncrement {
		// DEFAULT NULL on a NOT NULL column (MySQL's 1067).
		return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
	}
	if col.AutoIncrement {
		if _, null := col.defaultExpr.(*query.NullLiteral); !null {
			// An AUTO_INCREMENT column takes no DEFAULT (MySQL's 1067).
			return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
		}
	}
	if col.DefaultIsExpr {
		return nil
	}
	switch col.defaultExpr.(type) {
	case *query.StringLiteral, *query.NumberLiteral:
	default:
		return nil
	}
	v, err := EvalExpression(col.defaultExpr, nil)
	if err != nil || v == nil {
		return nil
	}
	if s, ok := v.(string); ok {
		if _, zero := parseZeroDate(s); zero {
			return nil
		}
	}
	invalid := fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
	if values := enumValues(col.SQLType); values != nil {
		if s, ok := v.(string); ok {
			found := false
			for _, m := range values {
				if strings.EqualFold(m, s) {
					found = true
					break
				}
			}
			if !found {
				return invalid
			}
		}
		return nil
	}
	tmp := &TableDef{Columns: []ColumnDef{*col}}
	var verr error
	strictWrites(func() {
		verr = enforceColumnTypes(tmp, []interface{}{hexForColumn(col.defaultExpr, col, v)})
	})
	if verr != nil {
		return invalid
	}
	return nil
}
