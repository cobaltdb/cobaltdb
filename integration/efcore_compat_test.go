package integration

import "testing"

// Statements EF Core (Pomelo) sends. An aggregate inside an expression over
// a derived table or a materialized view (COALESCE(SUM(x), 0.0), what EF
// emits for Sum) was handed to the aggregate evaluator as if COALESCE were
// the aggregate and came back NULL; without GROUP BY it failed with
// "unknown function: SUM". HAVING and ORDER BY there saw only the SELECT
// list, and their errors were dropped.
func TestAggregateExpressionsOverDerivedTables(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE b (id INT PRIMARY KEY, k INT, rating REAL)")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (1, 1, 3.25), (2, 1, 1.5), (3, 2, 7)")
	mustExec(t, db, ctx, "CREATE VIEW v AS SELECT k, rating FROM b ORDER BY id LIMIT 10")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"ef sum", "SELECT COALESCE(SUM(`t`.`rating`), 0.0) AS `S`, MAX(`t`.`rating`) AS `M` FROM (SELECT `e`.`rating`, 1 AS `Key` FROM b AS `e`) AS `t` GROUP BY `t`.`Key` LIMIT 2", "11.75|7"},
		{"no group by", "SELECT COALESCE(SUM(rating), 0), COUNT(*) + 1 FROM (SELECT * FROM b) t", "11.75|4"},
		{"grouped expressions", "SELECT k, COALESCE(SUM(rating), 0), MAX(rating) * 2 FROM (SELECT * FROM b) t GROUP BY k ORDER BY k", "1|4.75|6.5;2|7|14"},
		{"view", "SELECT COALESCE(SUM(rating), 0), CASE WHEN COUNT(*) > 1 THEN 'm' END FROM v", "11.75|m"},
		{"having aggregate", "SELECT k, COUNT(*) AS n FROM (SELECT * FROM b) t GROUP BY k HAVING SUM(rating) > 5", "2|1"},
		{"having alias", "SELECT k, COUNT(*) AS n FROM (SELECT * FROM b) t GROUP BY k HAVING n > 1", "1|2"},
		{"order by aggregate", "SELECT k FROM (SELECT * FROM b) t GROUP BY k ORDER BY SUM(rating) DESC, k", "2;1"},
		{"having filters all", "SELECT SUM(rating) FROM (SELECT * FROM b) t HAVING COUNT(*) > 5", ""},
	})
}

// EF Core writes DateTime values as TIMESTAMP('...'); the function was
// missing, so every insert of an entity with a DateTime failed.
func TestTimestampFunction(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"fsp kept", "SELECT TIMESTAMP('2024-01-02 03:04:05.000000')", "2024-01-02 03:04:05.000000"},
		{"date", "SELECT TIMESTAMP('2024-01-02')", "2024-01-02 00:00:00"},
		{"add time", "SELECT TIMESTAMP('2024-01-02 03:04:05', '01:00:00.5')", "2024-01-02 04:04:05.5"},
		{"day carry", "SELECT TIMESTAMP('2024-12-31', '24:00:00')", "2025-01-01 00:00:00"},
		{"null", "SELECT TIMESTAMP(NULL) IS NULL", "true"},
	})
	mustExec(t, db, ctx, "CREATE TABLE e (id INT PRIMARY KEY, created DATETIME(6))")
	mustExec(t, db, ctx, "INSERT INTO e VALUES (1, timestamp('2024-01-02 03:04:05.123000'))")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM e WHERE created > TIMESTAMP('2024-01-02')"); got != "1" {
		t.Fatalf("compare: %s", got)
	}
}
