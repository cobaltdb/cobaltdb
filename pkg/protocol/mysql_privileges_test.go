package protocol

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
)

// TestPrivilegeGrantsFromAccounts pins how the server's accounts become
// information_schema privilege rows: an administrator holds MySQL's 30
// static privileges on *.* with GRANT OPTION, another account USAGE plus
// its grants on *.*, a schema or a table.
func TestPrivilegeGrantsFromAccounts(t *testing.T) {
	a := auth.NewAuthenticator()
	a.Enable()
	if err := a.CreateUser("boss", "Boss-Pass-word-1!", true); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateUser("clerk", "Clerk-Pass-word-1!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("clerk", "", "orders", []string{"select", "insert"}); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	var clerk []string
	for _, g := range privilegeGrants(a) {
		counts[g.User]++
		if g.User == "clerk" {
			clerk = append(clerk, fmt.Sprintf("%s/%s/%s", g.Schema, g.Table, g.Privilege))
		}
		if g.User == "boss" && !g.Grantable {
			t.Errorf("admin privilege %s not grantable", g.Privilege)
		}
	}
	if counts["boss"] != 30 {
		t.Errorf("admin has %d privileges, want 30", counts["boss"])
	}
	if fmt.Sprint(clerk) != "[//USAGE /orders/SELECT /orders/INSERT]" {
		t.Errorf("clerk = %v", clerk)
	}
}
