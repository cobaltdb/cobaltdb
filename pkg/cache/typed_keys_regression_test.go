package cache

import "testing"

func TestTypedKeysRegression(t *testing.T) {
	seen := map[string]bool{}
	for _, v := range []any{[]string(nil), []string{}, []float64(nil), []float64{}, []any(nil), []any{}, map[string]any(nil), map[string]any{}, map[string]string(nil), map[string]string{}} {
		k := generateKey("SELECT ?", []any{v})
		if seen[k] {
			t.Errorf("key collision for %#v", v)
		}
		seen[k] = true
	}
}
