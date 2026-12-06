package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// An unqualified name a nested subquery reads from an enclosing query whose
// tables share it is ambiguous whether or not a row is ever produced: MySQL
// resolves names when it prepares the statement, so `WHERE 1=0`, empty
// tables, LIMIT 0 and COM_STMT_PREPARE all fail with 1052 (SQLSTATE 23000),
// naming the clause of the query holding the reference. CobaltDB checked
// only when a row was evaluated, so such statements returned no rows and
// prepared fine. The wanted results are MySQL 8.4.13's and 8.0.46's (the
// same on both).

var deepAmbiguitySetup = []string{
	`CREATE TABLE dp (id INT PRIMARY KEY, label VARCHAR(10))`,
	`CREATE TABLE e1 (id INT PRIMARY KEY)`,
	`CREATE TABLE e2 (id INT PRIMARY KEY)`,
	`CREATE TABLE d2 (id INT PRIMARY KEY, z INT)`,
	`INSERT INTO dp VALUES (1, 'a'), (2, 'b')`,
	`INSERT INTO d2 VALUES (7, 1)`,
}

// deepAmbiguityErrors are rejected before any row is read; name and clause
// are those of MySQL's 1052 message.
var deepAmbiguityErrors = []struct{ sql, name, clause string }{
	{`SELECT (SELECT (SELECT id)) AS v FROM dp p, dp q WHERE 1=0`, "id", "field list"},
	{`SELECT (SELECT id) AS v FROM dp p, dp q WHERE 1=0`, "id", "field list"},
	{`SELECT (SELECT (SELECT id)) FROM e1, e2`, "id", "field list"},
	{`SELECT (SELECT id) FROM e1, e2`, "id", "field list"},
	{`SELECT (SELECT (SELECT id)) FROM dp p, dp q LIMIT 0`, "id", "field list"},
	{`SELECT 1 FROM dp p, dp q WHERE 1=0 AND EXISTS (SELECT 1 WHERE id = 1)`, "id", "where clause"},
	{`SELECT COUNT(*) FROM e1, e2 WHERE EXISTS (SELECT 1 WHERE id = 1)`, "id", "where clause"},
	{`SELECT 1 FROM dp p, dp q WHERE p.id IN (SELECT (SELECT id)) AND 1=0`, "id", "field list"},
	{`SELECT (SELECT (SELECT label)) FROM dp p, (SELECT 1 AS label) d WHERE 1=0`, "label", "field list"},
	{`WITH c AS (SELECT id FROM dp) SELECT (SELECT (SELECT id)) FROM c, dp WHERE 1=0`, "id", "field list"},
	{`SELECT p.id FROM dp p, dp q WHERE 1=0 ORDER BY (SELECT label)`, "label", "field list"},
	// d2 has no label: the innermost label skips it and is ambiguous above.
	{`SELECT (SELECT (SELECT label) FROM d2) FROM dp p, dp q WHERE 1=0`, "label", "field list"},
	{`SELECT (SELECT 1 FROM d2 WHERE z = (SELECT label)) FROM dp p, dp q WHERE 1=0`, "label", "field list"},
	// Populated controls.
	{`SELECT (SELECT (SELECT id)) FROM dp p, dp q`, "id", "field list"},
	{`SELECT (SELECT id) FROM dp p, dp q`, "id", "field list"},
}

// deepAmbiguityAccepted resolve every name; want is the rows.
var deepAmbiguityAccepted = []struct{ sql, want string }{
	// d2.id is nearer than the ambiguous outer id.
	{`SELECT (SELECT (SELECT id) FROM d2) FROM dp p, dp q WHERE 1=0`, ""},
	{`SELECT (SELECT (SELECT id) FROM d2) FROM dp p, dp q`, "7;7;7;7"},
	{`SELECT (SELECT 1 FROM d2 WHERE z = (SELECT id)) FROM dp p, dp q WHERE 1=0`, ""},
	// Merged and qualified names.
	{`SELECT (SELECT (SELECT id)) FROM dp p JOIN dp q USING (id) WHERE 1=0`, ""},
	{`SELECT (SELECT (SELECT id)) FROM dp p NATURAL JOIN dp q WHERE 1=0`, ""},
	{`SELECT (SELECT (SELECT p.id)) FROM dp p, dp q WHERE 1=0`, ""},
	// Unambiguous queries without rows.
	{`SELECT (SELECT (SELECT id)) FROM e1`, ""},
	{`SELECT (SELECT (SELECT id)) FROM dp WHERE 1=0`, ""},
	{`SELECT (SELECT id FROM e1) FROM dp p, dp q WHERE 1=0`, ""},
	{`SELECT (SELECT (SELECT z)) FROM d2, e1`, ""},
}

func TestDeepCorrelationAmbiguityWithoutRows(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range deepAmbiguitySetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range deepAmbiguityErrors {
		want := fmt.Sprintf("ambiguous column name: %s in %s", tc.name, tc.clause)
		if got := rowsToStr(t, db, ctx, tc.sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, want) {
			t.Errorf("%s = %q, want an error containing %q", tc.sql, got, want)
		}
	}
	for _, tc := range deepAmbiguityAccepted {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// Over the MySQL protocol the error comes from COM_STMT_PREPARE itself
// (go-sql-driver's Prepare sends only that command), not from executing
// the statement, and from a text query.
func TestDeepCorrelationAmbiguityAtPrepare(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, q := range deepAmbiguitySetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	isAmbiguity := func(err error, name, clause string) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error 1052", err)
		}
		want := fmt.Sprintf("Column '%s' in %s is ambiguous", name, clause)
		if me.Number != 1052 || string(me.SQLState[:]) != "23000" || me.Message != want {
			return fmt.Sprintf("got %d %s %q, want 1052 23000 %q", me.Number, me.SQLState[:], me.Message, want)
		}
		return ""
	}
	for _, tc := range deepAmbiguityErrors {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1052 from COM_STMT_PREPARE", tc.sql)
		} else if msg := isAmbiguity(err, tc.name, tc.clause); msg != "" {
			t.Errorf("prepare %s: %s", tc.sql, msg)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if msg := isAmbiguity(err, tc.name, tc.clause); msg != "" {
			t.Errorf("query %s: %s", tc.sql, msg)
		}
	}
	for _, tc := range deepAmbiguityAccepted {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err := stmt.QueryContext(ctx)
		if err != nil {
			_ = stmt.Close()
			t.Errorf("execute %s: %v", tc.sql, err)
			continue
		}
		var got []string
		for rows.Next() {
			var v sql.NullString
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			got = append(got, v.String)
		}
		_ = rows.Close()
		_ = stmt.Close()
		if strings.Join(got, ";") != tc.want {
			t.Errorf("execute %s = %q, want %q", tc.sql, strings.Join(got, ";"), tc.want)
		}
	}
}
