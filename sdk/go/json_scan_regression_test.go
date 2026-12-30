package cobaltdb

import "testing"

func TestJSONScanRegression(t *testing.T) {
	var j JSON
	const doc = `{"ids":[9007199254740993,18446744073709551615]}`
	if err := j.Scan(doc); err != nil {
		t.Fatal(err)
	}
	if v, err := j.Value(); err != nil || string(v.([]byte)) != doc {
		t.Fatalf("round trip %s, %v", v, err)
	}
	for _, s := range []string{"{", "null true", "[]!"} {
		if err := j.Scan(s); err == nil || j.Valid || j.Data != nil {
			t.Errorf("accepted %q as %+v", s, j)
		}
	}
}
