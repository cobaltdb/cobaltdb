package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// SET PERSIST sets the server's transaction characteristics like SET
// GLOBAL (PERSIST_ONLY changes nothing here), sessions start with the
// server's values, tx_isolation/tx_read_only read the session's
// transaction_* values, and SHOW GLOBAL VARIABLES lists the server's.
func TestTransactionVariableScopes(t *testing.T) {
	t.Cleanup(func() {
		catalog.SetServerTransactionIsolation(catalog.DefaultTransactionIsolation)
		catalog.SetServerTransactionReadOnly(false)
	})
	db, err := Open(":memory:", EmbeddedOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	one := func(ctx context.Context, q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out string
		for rows.Next() {
			vals := make([]interface{}, len(rows.Columns()))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			out += strings.TrimSuffix(fmt.Sprintln(vals...), "\n") + ";"
		}
		return out
	}
	exec := func(ctx context.Context, q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	a := WithSession(context.Background(), NewSession())
	exec(a, "SET PERSIST_ONLY transaction_isolation = 'SERIALIZABLE'")
	if got := catalog.ServerTransactionIsolation(); got != catalog.DefaultTransactionIsolation {
		t.Fatalf("PERSIST_ONLY changed the server's level: %s", got)
	}
	exec(a, "SET PERSIST transaction_isolation = 'READ-COMMITTED'")
	exec(a, "SET PERSIST transaction_read_only = ON")
	if got := one(a, "SELECT @@transaction_isolation, @@transaction_read_only"); got != "REPEATABLE-READ 0;" {
		t.Errorf("the session kept its values: got %q", got)
	}
	if got := one(a, "SHOW GLOBAL VARIABLES LIKE 'transaction_%'"); got != "transaction_alloc_block_size 8192;transaction_allow_batching OFF;transaction_isolation READ-COMMITTED;transaction_prealloc_size 4096;transaction_read_only ON;" {
		// MySQL 8.4's list, in its byte order of names
		t.Errorf("SHOW GLOBAL VARIABLES: got %q", got)
	}
	b := WithSession(context.Background(), NewSession())
	if got := one(b, "SELECT @@tx_isolation, @@tx_read_only, @@session.transaction_isolation"); got != "READ-COMMITTED 1 READ-COMMITTED;" {
		t.Errorf("a new session: got %q", got)
	}
	exec(b, "SET tx_isolation = 2")
	exec(b, "SET tx_read_only = 0")
	if got := one(b, "SELECT @@transaction_isolation, @@transaction_read_only"); got != "REPEATABLE-READ 0;" {
		t.Errorf("tx_ aliases: got %q", got)
	}
	if _, err := db.Exec(b, "SET transaction_isolation = 'READ COMMITTED'"); err == nil {
		t.Error("a level with a space was accepted")
	}
}
