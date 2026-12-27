package engine

import "testing"

// When MySQL reads a multi-table UPDATE or DELETE's first table first
// (its conditions leave about one row), a conversion strict mode refuses
// there fails the statement even for a row that joins nothing ('abc' = 5 below; two
// characters such as 'x9' pass quietly, as MySQL's length check misses
// them). The errors are MySQL 8.4's.
func TestJoinedDataChangeRefusesMainTableConversion(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	setup := func(rows string) {
		execAll(t, db, ctx,
			"DROP TABLE IF EXISTS sc, sd",
			"CREATE TABLE sc (id INT PRIMARY KEY, s VARCHAR(10), y INT)",
			"CREATE TABLE sd (id INT PRIMARY KEY, v INT)",
			"INSERT INTO sc VALUES "+rows,
			"INSERT INTO sd VALUES (1, 3), (2, 7), (3, 0)")
	}
	for _, c := range []struct{ rows, stmt, want string }{
		{"(1, 'x9', 0), (2, 'x9', 0), (3, '', 0), (4, '3.5', 0), (5, 'x9', 0), (6, '', 0), (7, 'abc', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s = 5", "Truncated incorrect DOUBLE value: 'abc'"},
		{"(1, 'x9', 0), (2, 'x9', 0), (3, '', 0), (4, '3.5', 0), (5, 'x9', 0), (6, '', 0), (7, 'abc', 0)",
			"DELETE sc FROM sc JOIN sd ON sc.id = sd.id WHERE sc.s = 5", "Truncated incorrect DOUBLE value: 'abc'"},
		{"(1, 'x9', 0), (2, 'x9', 0), (3, '', 0), (4, '3.5', 0), (5, 'x9', 0), (6, '', 0), (7, 'abc', 0)",
			"UPDATE sc, sd SET sc.y = sd.v WHERE sc.id = sd.id AND sc.s = 5", "Truncated incorrect DOUBLE value: 'abc'"},
		{"(1, '1e2', 0), (2, '3.5', 0), (3, '-2', 0), (4, '0', 0), (5, '5x', 0), (6, NULL, 0), (7, '2024-01-01', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s BETWEEN 5 AND 100", "Truncated incorrect DOUBLE value: '5x'"},
		{"(1, 'x9', 0), (2, 'x9', 0), (3, '', 0), (4, '3.5', 0), (5, 'x9', 0), (6, '', 0), (7, 'ab', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s = 5", ""},
		// Conditions leaving more than one row of sc by MySQL's filter
		// estimates make it read sd first and meet only joined rows.
		{"(1, '0', 0), (2, 'x9', 0), (3, 'x9', 0), (4, '12', 0), (5, '5x', 0), (6, '0', 0), (7, '5x', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s IN (12, 7)", ""},
		{"(1, '0', 0), (2, 'x9', 0), (3, 'x9', 0), (4, '12', 0), (5, '5x', 0), (6, '0', 0), (7, '5x', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s > 5", ""},
		{"(1, '0', 0), (2, 'x9', 0), (3, 'x9', 0), (4, '12', 0), (5, '5x', 0), (6, '0', 0), (7, '5x', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s + 0 > 1", ""},
		{"(1, '0', 0), (2, 'x9', 0), (3, 'x9', 0), (4, '12', 0), (5, '5x', 0), (6, '0', 0), (7, '5x', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.s >= 5 AND sc.s <= 100", "Truncated incorrect DOUBLE value: '5x'"},
		// A primary key equality reads sc's row 5 alone, which joins nothing.
		{"(1, '0', 0), (2, 'x9', 0), (3, 'x9', 0), (4, '12', 0), (5, '5x', 0), (6, '0', 0), (7, '5x', 0)",
			"UPDATE sc JOIN sd ON sc.id = sd.id SET sc.y = sd.v WHERE sc.id = 5 AND sc.s = 100", ""},
	} {
		setup(c.rows)
		_, err := db.Exec(ctx, c.stmt)
		got := ""
		if err != nil {
			got = err.Error()
		}
		if got != c.want {
			t.Errorf("%s over %s: error %q, want %q", c.stmt, c.rows, got, c.want)
		}
		if err != nil {
			if n := queryRowsText(t, db, ctx, "SELECT COUNT(*) FROM sc WHERE y <> 0"); n != "0" {
				t.Errorf("%s: %s rows changed after the error", c.stmt, n)
			}
		}
	}
}
