package engine

import "testing"

// A JSON_TABLE document may read the outer query's row (MySQL 8.0.14's
// outer references), qualified or by a bare name only the outer table
// has, also from a query nested deeper; it failed with "unknown column
// in the document argument".
func TestJSONTableOuterReference(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE jo (id INT PRIMARY KEY, j JSON)",
		"CREATE TABLE jw (id INT PRIMARY KEY, w INT)",
		"INSERT INTO jo VALUES (1, '[1,2]'), (2, '[3]'), (3, '[]')",
		"INSERT INTO jw VALUES (1, 5), (2, 6), (3, 7), (4, 8)")
	for q, want := range map[string]string{
		"SELECT id, (SELECT SUM(x) FROM JSON_TABLE(jo.j, '$[*]' COLUMNS (x INT PATH '$')) jt) FROM jo ORDER BY id":                                                      "1,3 2,3 3,<nil>",
		"SELECT id, (SELECT SUM(x) FROM JSON_TABLE(j, '$[*]' COLUMNS (x INT PATH '$')) jt) FROM jo ORDER BY id":                                                         "1,3 2,3 3,<nil>",
		"SELECT id, (SELECT COUNT(*) FROM jw WHERE EXISTS (SELECT 1 FROM JSON_TABLE(j, '$[*]' COLUMNS (x INT PATH '$')) jt WHERE jt.x + 4 = jw.w)) FROM jo ORDER BY id": "1,2 2,1 3,0",
		"SELECT id, (SELECT SUM(x * w) FROM jw JOIN JSON_TABLE(jo.j, '$[*]' COLUMNS (x INT PATH '$')) jt ON jt.x = jw.id) FROM jo ORDER BY id":                          "1,17 2,21 3,<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
