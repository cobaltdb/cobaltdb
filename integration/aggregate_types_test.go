package integration

import "testing"

// Aggregates read their arguments as MySQL 8.4 does: BIT_AND/OR/XOR of a
// DATE, DATETIME or TIME column use its number (BIT_OR of DATEs ORs the
// YYYYMMDD values; it read 2024 from the text) and of an ENUM its
// position, STD/VARIANCE of text count each value by its leading number
// (0 for 'a'; they were NULL), and JSON_ARRAYAGG/JSON_OBJECTAGG of no rows
// are NULL inside expressions too (JSON_LENGTH(JSON_ARRAYAGG(x)) was 1).
func TestAggregateArgumentTypes(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE ga (id INT PRIMARY KEY, g INT, h VARCHAR(5), dt DATE, t DATETIME, tm TIME, e ENUM('x','y','z'))")
	mustExec(t, db, ctx, "INSERT INTO ga VALUES (1, 1, 'a', '2024-02-29', '2024-01-01 00:00:00', '10:30:00', 'y'), (2, 1, 'b', '1999-12-31', '2023-12-31 23:59:59', '-01:00:00', 'z'), (3, 2, NULL, NULL, NULL, NULL, NULL)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT BIT_OR(dt), BIT_AND(dt), BIT_XOR(dt) FROM ga", "20307967|19923493|384474"},
		{"SELECT BIT_OR(t), BIT_OR(tm), BIT_AND(e), BIT_OR(e) FROM ga", "20267805960055|18446744073709542136|2|3"},
		{"SELECT STD(h), VARIANCE(h), STDDEV_SAMP(h) FROM ga", "0|0|0"},
		{"SELECT JSON_LENGTH(JSON_ARRAYAGG(id)), JSON_ARRAYAGG(id) IS NULL, JSON_LENGTH(JSON_OBJECTAGG(id, id)) FROM ga WHERE 1 = 0", "NULL|true|NULL"},
		{"SELECT g, BIT_OR(dt) FROM ga GROUP BY g ORDER BY g", "1|20307967;2|0"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
