package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// information_schema.SCHEMATA and SHOW DATABASES listed only the session's
// database name, not the names CREATE DATABASE recorded. Zabbix's container
// checks `SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE
// SCHEMA_NAME='zabbix'` before creating its schema, so on every restart it
// found nothing and failed with "table already exists". The name was also
// lost in a crash right after CREATE DATABASE: it was not persisted until
// the next DDL or checkpoint. A session without a database that asked for
// `table_schema = 'zabbix'` found no tables either: they were reported
// under the session's name only.
func TestCreatedDatabasesAreListed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "names.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE dbversion (mandatory INT)")
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "CREATE DATABASE Zabbix") // the last statement before the crash
	list := func(db *engine.DB, q string) string {
		t.Helper()
		ctx := engine.WithSession(context.Background(), engine.NewSession())
		r, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		var out []string
		for r.Next() {
			var v any
			if err := r.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(v))
		}
		return strings.Join(out, ",")
	}
	check := func(db *engine.DB, when string) {
		t.Helper()
		for q, want := range map[string]string{
			"SHOW DATABASES": "cobaltdb,information_schema,zabbix",
			"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME":         "cobaltdb,information_schema,zabbix",
			"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = 'zabbix'": "zabbix",
			// A session without a database asks for the tables of one of
			// the database's names (Zabbix's container, before loading its
			// schema); an unknown name has none.
			"SELECT 1 FROM information_schema.tables WHERE table_schema='zabbix' and table_name='dbversion'":            "1",
			"SELECT TABLE_SCHEMA FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'zabbix'":                          "zabbix",
			"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'other' AND TABLE_NAME = 'dbversion'": "0",
		} {
			if got := list(db, q); got != want {
				t.Errorf("%s: %s = %q, want %q", when, q, got, want)
			}
		}
	}
	check(db, "created")
	crashed, err := engine.Open(copyForCrash(t, path), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer crashed.Close()
	check(crashed, "after a crash")
}

func TestCreateAndAlterDatabaseRowsAffected(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())

	res, err := db.Exec(ctx, "CREATE DATABASE parity_second")
	if err != nil {
		t.Fatalf("CREATE DATABASE: %v", err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("CREATE DATABASE RowsAffected = %d, want 1", res.RowsAffected)
	}

	res, err = db.Exec(ctx, "CREATE DATABASE IF NOT EXISTS parity_second")
	if err != nil {
		t.Fatalf("CREATE DATABASE IF NOT EXISTS existing: %v", err)
	}
	// MySQL 8.4 counts the row and notes 1007 ("1 row affected, 1 warning").
	if res.RowsAffected != 1 {
		t.Fatalf("CREATE DATABASE IF NOT EXISTS existing RowsAffected = %d, want 1", res.RowsAffected)
	}

	res, err = db.Exec(ctx, "CREATE DATABASE IF NOT EXISTS parity_third")
	if err != nil {
		t.Fatalf("CREATE DATABASE IF NOT EXISTS new: %v", err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("CREATE DATABASE IF NOT EXISTS new RowsAffected = %d, want 1", res.RowsAffected)
	}

	res, err = db.Exec(ctx, "ALTER DATABASE parity_second COLLATE utf8mb4_0900_ai_ci")
	if err != nil {
		t.Fatalf("ALTER DATABASE: %v", err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("ALTER DATABASE RowsAffected = %d, want 1", res.RowsAffected)
	}
}
