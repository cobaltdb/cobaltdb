package integration

import "testing"

// A FROM-less SELECT with an aggregate accepted only bare aggregate calls:
// SELECT 'x', COUNT(*) failed with "aggregate functions required in this
// context", and COUNT(NULL) counted 1. It runs over one row now, as
// MySQL's implicit DUAL.
func TestAggregateWithoutFrom(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"constant items", "SELECT 'd', COUNT(DISTINCT 0), MAX(0)", "d|1|0"},
		{"null and expressions", "SELECT COUNT(NULL), COUNT(*) + 1, SUM(NULL)", "0|2|NULL"},
		{"having", "SELECT COUNT(*) AS n HAVING n > 5", ""},
		{"where false", "SELECT COUNT(*) WHERE 1 = 0", "0"},
		{"window", "SELECT ROW_NUMBER() OVER (), 5", "1|5"},
	})
}

// Constant and expression items next to a window function over a derived
// table or CTE were projected as NULL.
func TestWindowOverDerivedKeepsExpressions(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"derived", "SELECT z + 1, 'k', ROW_NUMBER() OVER () FROM (SELECT 1 AS z) d", "2|k|1"},
		{"cte", "WITH c AS (SELECT 1 AS z UNION ALL SELECT 2) SELECT z * 10, SUM(z) OVER () FROM c ORDER BY 1", "10|3;20|3"},
	})
}

// Numeric functions read hex literals as numbers (SQRT(0x10) failed with
// "SQRT requires a numeric argument", ROUND(0x41) was 0), and UNION /
// DISTINCT treat TRUE as 1.
func TestHexNumericFunctionsAndBooleanDedup(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"hex functions", "SELECT ABS(0x41), ROUND(0x41), SQRT(0x10), MOD(0x41, 10), POW(0x02, 3)", "65|65|4|5|8"},
		{"union", "SELECT COUNT(*) FROM (SELECT 1 UNION SELECT TRUE) d", "1"},
		{"distinct", "SELECT COUNT(*) FROM (SELECT DISTINCT x FROM (SELECT 1 AS x UNION ALL SELECT TRUE) d) e", "1"},
	})
}
