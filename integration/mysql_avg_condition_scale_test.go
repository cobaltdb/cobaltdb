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

// TestMySQLAvgOfConditionIsDecimal pins MySQL's result of AVG over a
// condition (the ratio idiom AVG(status = 'done')): conditions are
// integers, so the average is a DECIMAL with scale 4 (0.3333), as for an
// integer column. It came out as a float (0.3333333333333333) and grouped
// ratios as 0 and 1 instead of 0.0000 and 1.0000.
func TestMySQLAvgOfConditionIsDecimal(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE ta (id INT, st VARCHAR(10), n INT)",
		"INSERT INTO ta VALUES (1, 'done', 1), (2, 'open', 2), (3, 'open', 4)",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT AVG(st = 'done') FROM ta":                     "0.3333",
		"SELECT AVG(n > 1) FROM ta":                           "0.6667",
		"SELECT AVG(id IN (1, 2)) FROM ta":                    "0.6667",
		"SELECT AVG(NOT st LIKE 'd%') FROM ta":                "0.6667",
		"SELECT AVG(n > 1) FROM ta WHERE st = 'done'":         "0.0000",
		"SELECT AVG(n) FROM ta":                               "2.3333",
		"SELECT AVG(n BETWEEN 2 AND 3 OR id IS NULL) FROM ta": "0.3333",
	} {
		var got string
		if err := db.QueryRowContext(ctx, q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
