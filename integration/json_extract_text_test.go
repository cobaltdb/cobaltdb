package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// A JSON string extracted with -> or JSON_EXTRACT reached MySQL clients
// without its quotes when it read as JSON ("10" came as the number 10,
// "[1]" as an array); a column holding a JSON null lost its JSON type, so
// its strings came unquoted too (v instead of "v"), and a UNION dropped
// the type. JSON_EXTRACT with several paths returned the first value, not
// an array. ->> and JSON_UNQUOTE(JSON_EXTRACT()) of a non-string gave 1 for
// true and NULL or Go text for objects. Expected values are MySQL 8.4's.
func TestJSONExtractTextOverMySQLProtocol(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE jt (id INT PRIMARY KEY, j JSON)",
		`INSERT INTO jt VALUES (2, '{"k":"v"}'), (3, '{"k":"10"}'), (4, '{"k":true}'), (5, '{"k":"null"}'),
			(6, '{"k":null}'), (7, '{"k":"[1]"}'), (9, '{"k":{"x":"1"}}'), (10, NULL)`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	query := func(q string) string {
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				if v.Valid {
					parts = append(parts, v.String)
				} else {
					parts = append(parts, "NULL")
				}
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	for q, want := range map[string]string{
		"SELECT id, j->'$.k', JSON_EXTRACT(j, '$.k', '$.z'), j->>'$.k' FROM jt ORDER BY id": `2 "v" ["v"] v|3 "10" ["10"] 10|` +
			`4 true [true] true|5 "null" ["null"] null|6 null [null] null|7 "[1]" ["[1]"] [1]|` +
			`9 {"x": "1"} [{"x": "1"}] {"x": "1"}|10 NULL NULL NULL`,
		"SELECT j->'$.k' FROM jt WHERE id = 3 UNION ALL SELECT j->'$.k' FROM jt WHERE id = 2":                `"10"|"v"`,
		"SELECT id, JSON_UNQUOTE(JSON_EXTRACT(j, '$.k')) FROM jt WHERE id IN (4, 6, 9) ORDER BY id":          `4 true|6 null|9 {"x": "1"}`,
		`SELECT JSON_EXTRACT('{"a":1,"b":[2]}', '$.a', '$.b', '$.c'), JSON_EXTRACT('{"a":1}', '$.x', '$.y')`: `[1, [2]] NULL`,
	} {
		if got := query(q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}
