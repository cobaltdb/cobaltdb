package protocol

import "testing"

// Duplicate-key errors went out as "UNIQUE constraint failed: code";
// clients read the key name from MySQL's wording (Prisma's P2002 target).
func TestMySQLDuplicateEntryMessage(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"UNIQUE constraint failed: code (duplicate value 'm')", "Duplicate entry 'm' for key 'code'"},
		{"UNIQUE constraint failed: duplicate primary key value '7'", "Duplicate entry '7' for key 'PRIMARY'"},
		{"UNIQUE constraint failed: duplicate value 'x' in index users_email", "Duplicate entry 'x' for key 'users_email'"},
		{"commit conflict: UNIQUE constraint failed: index users_email", "Duplicate entry '' for key 'users_email'"},
		{"duplicate entry '3' for key 'PRIMARY'", "Duplicate entry '3' for key 'PRIMARY'"},
		{"Duplicate entry 'a' for key 't.k'", "Duplicate entry 'a' for key 't.k'"},
	} {
		if got := mysqlDuplicateEntryMessage(tc.in); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.in, got, tc.want)
		}
	}
}
