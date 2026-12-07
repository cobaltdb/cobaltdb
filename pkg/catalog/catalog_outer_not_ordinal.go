package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// outerValueNotOrdinal keeps an outer reference of a subquery's GROUP BY
// or ORDER BY item from being read as a column position once its value
// replaced it: only an integer literal written in the clause is a
// position (MySQL 8.4 SELECT: "Column positions are integers and begin
// with 1"), while an outer column is a constant of the outer row. The
// substituted number literal is wrapped as n + 0 (notAnOrdinal), which
// sorts and groups the same; an item that was a literal already, a real
// position, is returned as it was resolved.
func outerValueNotOrdinal(item, resolved query.Expression) query.Expression {
	if _, wasLiteral := item.(*query.NumberLiteral); wasLiteral {
		return resolved
	}
	return notAnOrdinal(resolved)
}
