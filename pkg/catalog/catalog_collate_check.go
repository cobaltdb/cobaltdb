package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// mysqlCollationCharset is the character set of a MySQL 8.4 collation
// (utf8_x is utf8mb3_x), "" for a name MySQL does not know.
func mysqlCollationCharset(name string) string {
	name = strings.ToLower(name)
	if rest, ok := strings.CutPrefix(name, "utf8_"); ok {
		name = "utf8mb3_" + rest
	}
	for _, c := range mysqlCollations {
		if c.name == name {
			return c.charset
		}
	}
	return ""
}

// CheckCollate is MySQL's check of `operand COLLATE name` in MySQL
// sessions (updateSetSequential; the embedded API keeps SQLite's
// NOCASE and friends): an unknown collation is 1273, and a string
// literal operand, whose character set is its introducer's or the
// connection's, must be of the collation's character set (1253). Other
// operands are not checked: columns are stored as utf8mb4 whatever
// character set they declare.
func (ctx *EvalContext) CheckCollate(operand query.Expression, collation string) error {
	if collation == "binary" || !updateSetSequential() {
		return nil // BINARY x
	}
	want := mysqlCollationCharset(collation)
	if want == "" {
		return fmt.Errorf("Unknown collation: '%s'", collation) //nolint:staticcheck // MySQL's message (1273)
	}
	lit, ok := operand.(*query.StringLiteral)
	if !ok {
		return nil
	}
	have := ""
	switch {
	case lit.Introducer != "":
		have = strings.ToLower(strings.TrimPrefix(lit.Introducer, "_"))
		if have == "utf8" {
			have = "utf8mb3"
		}
	case lit.Hex:
		have = "binary"
	default:
		conn := DefaultCollation
		if ctx != nil && ctx.Catalog != nil {
			conn = ctx.Catalog.literalCollation()
		}
		have = mysqlCollationCharset(conn)
	}
	if have == "" || have == want {
		return nil
	}
	return fmt.Errorf("COLLATION '%s' is not valid for CHARACTER SET '%s'", collation, have) //nolint:staticcheck // MySQL's message (1253)
}
