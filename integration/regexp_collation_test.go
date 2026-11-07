package integration

import "testing"

// MySQL's regular expressions follow the collation of their arguments:
// on a case-insensitive column `s REGEXP '^ap'` matches 'Apple'. They
// always matched case-sensitively. Expected results are MySQL 8.4's.
func TestRegexpFollowsCollation(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE r (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, b VARCHAR(20) COLLATE utf8mb4_bin)",
		"INSERT INTO r VALUES (1,'Apple','Apple'),(2,'apple','apple'),(3,'APRICOT','APRICOT')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT id FROM r WHERE s REGEXP '^ap' ORDER BY id", "1;2;3"},
		{"SELECT id FROM r WHERE b REGEXP '^ap' ORDER BY id", "2"},
		{"SELECT id FROM r WHERE REGEXP_LIKE(s, '^ap', 'c') ORDER BY id", "2"},
		{"SELECT id FROM r WHERE s NOT REGEXP 'LE$' ORDER BY id", "3"},
		{"SELECT id FROM r WHERE s COLLATE utf8mb4_bin REGEXP 'ap' ORDER BY id", "2"},
		{"SELECT id, REGEXP_INSTR(s, 'p'), REGEXP_SUBSTR(s, 'P+'), REGEXP_REPLACE(s, 'p', '_') FROM r ORDER BY id",
			"1|2|pp|A__le;2|2|pp|a__le;3|2|P|A_RICOT"},
		{"SELECT id, REGEXP_LIKE(b, 'ple', 'i') + 0, REGEXP_LIKE(s, 'PLE', 'ci') + 0 FROM r ORDER BY id", "1|1|1;2|1|1;3|0|0"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
}
