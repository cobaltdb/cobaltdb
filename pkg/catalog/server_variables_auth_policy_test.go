package catalog

import "testing"

func TestAuthenticationPolicySystemVariable(t *testing.T) {
	v, ok := serverInfoVariable("authentication_policy")
	if !ok {
		t.Fatal("ServerInfoVariable(authentication_policy) not found")
	}
	if v != "*,," {
		t.Fatalf("authentication_policy = %v, want %q", v, "*,,")
	}
	v, ok = serverInfoVariable("default_authentication_plugin")
	if !ok || v != "caching_sha2_password" {
		t.Fatalf("default_authentication_plugin = (%v, %v), want (%q, true)", v, ok, "caching_sha2_password")
	}
}
