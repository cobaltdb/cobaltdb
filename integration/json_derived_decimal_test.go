package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDerivedJSONExtractionCompares pins a derived table's, CTE's or
// view's column of JSON extractions (SELECT j->'$.k' x ...) to MySQL's JSON
// comparison and order in the outer query: x = 'v' matched the number 0
// (a string compared with 0), x = 1 matched true, x > 0 missed the string
// "v", and ORDER BY x put "v" last.
func TestDerivedJSONExtractionCompares(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dj (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO dj VALUES (1, '{"k":"v"}'), (2, '{"k":1}'), (3, '{"k":0}'), (4, NULL), (5, '{"k":[1]}'), (6, '{"k":true}')`)
	mustExec(t, db, ctx, "CREATE VIEW djv AS SELECT id, j->'$.k' x FROM dj")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM (SELECT id, j->'$.k' x FROM dj) d WHERE x > 0 ORDER BY id", "1;2;5;6"},
		{"SELECT id FROM (SELECT id, j->'$.k' x FROM dj) d WHERE x = 1 ORDER BY id", "2"},
		{"SELECT id FROM (SELECT id, j->'$.k' x FROM dj) d WHERE x = 'v' ORDER BY id", "1"},
		{"SELECT id FROM (SELECT id, j->'$.k' x FROM dj) d ORDER BY x, id", "4;3;2;1;5;6"},
		{"WITH c AS (SELECT id, j->'$.k' x FROM dj) SELECT id FROM c WHERE x > 0 ORDER BY id", "1;2;5;6"},
		{"SELECT id FROM djv WHERE x > 0 ORDER BY id", "1;2;5;6"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}

// TestJSONDecimalDivision pins the digits MySQL embeds in JSON for a
// DECIMAL division (whole nine-digit words, truncated: 1/3 is
// 0.333333333) and the scale of DECIMAL products with integer columns
// (p * id of a DECIMAL(10,2) p is 6.00). JSON held the division as a
// double (0.3333333333333333) or at the SQL scale (0.3333).
func TestJSONDecimalDivision(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jd (id INT, p DECIMAL(10,2), f DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO jd VALUES (1, 2.50, 1.5), (2, 3.00, 2.5)")
	for _, c := range []struct{ q, want string }{
		{"SELECT JSON_ARRAY(1/3, 1.5/3, 1.123456/3, 1.5/2.25, 2/3*3, 1/3 + 0.5, -7/3)",
			"[0.333333333, 0.500000000, 0.374485333333333333, 0.666666666666666666, 1.999999998, 0.833333333, -2.333333333]"},
		{"SELECT JSON_ARRAY(CAST(1 AS DECIMAL(10,2))/3, 1e0/3)", "[0.333333333, 0.3333333333333333]"},
		{"SELECT JSON_ARRAYAGG(p * id) FROM jd", "[2.50, 6.00]"},
		{"SELECT JSON_ARRAYAGG(p / 2) FROM jd", "[1.250000000, 1.500000000]"},
		{"SELECT JSON_OBJECT('t', SUM(p) / COUNT(*), 'n', COUNT(*) / 3) FROM jd", `{"n": 0.666666666, "t": 2.750000000}`},
		{"SELECT JSON_OBJECT('d', f / 2, 'e', 1 / id) FROM jd WHERE id = 2", `{"d": 1.25, "e": 0.500000000}`},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
