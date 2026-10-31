package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// JSON went to MySQL clients as stored ({"zz":1,"a":2}) or as Go printed
// it; MySQL prints its canonical form. Expected strings are MySQL 8.4's.
func TestMySQLJSONResultText(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, q := range []string{
		"CREATE TABLE j (id INT PRIMARY KEY, d JSON)",
		`INSERT INTO j VALUES (1, '{"zz":1,"a":[1,2],"bb":{"y":true,"x":null}}')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT d FROM j", `{"a": [1, 2], "bb": {"x": null, "y": true}, "zz": 1}`},
		{"SELECT d->'$.a' FROM j", `[1, 2]`},
		{"SELECT d->>'$.zz' FROM j", `1`},
		{`SELECT JSON_EXTRACT('{"a":"x"}', '$.a')`, `"x"`},
		{`SELECT JSON_OBJECT('b', 1, 'a', 'x/y<>', 'u', 'ü')`, `{"a": "x/y<>", "b": 1, "u": "ü"}`},
		{`SELECT JSON_ARRAY(1, 'a', NULL, TRUE)`, `[1, "a", null, true]`},
		{`SELECT JSON_SET('{"a":1}', '$.b', 2)`, `{"a": 1, "b": 2}`},
	} {
		var got string
		if err := db.QueryRowContext(ctx, tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
