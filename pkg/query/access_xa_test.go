package query

import "testing"

// XA statements are transaction control any user may run (the MySQL
// protocol lets them through by their first word; the native protocol
// asks RequiredTableAccess, which made them admin-only).
func TestXAStatementAccess(t *testing.T) {
	for _, q := range []string{"XA START 'g'", "XA END 'g'", "XA PREPARE 'g'", "XA COMMIT 'g'", "XA ROLLBACK 'g'", "XA RECOVER"} {
		st, err := Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		checks, adminOnly, tableless := RequiredTableAccess(st)
		if len(checks) != 0 || adminOnly || !tableless {
			t.Errorf("%s: checks %v admin %v tableless %v", q, checks, adminOnly, tableless)
		}
	}
}
