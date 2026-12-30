package catalog

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestRegressionF103(t *testing.T) {
	check := func(i int) (string, string) {
		keys := []string{"a", "*", "**", ".*", "[0]", "$", "\x00key"}
		key := keys[i]
		q, _ := json.Marshal(key)
		path := "$." + string(q)
		doc, _ := json.Marshal(map[string]interface{}{key: 7, "other": 8})
		got, e := JSONExtract(string(doc), path)
		if e != nil {
			return fmt.Sprint(e), "7"
		}
		return fmt.Sprint(got), "7"
	}
	for i := 0; i < 7; i++ {
		got, want := check(i)
		fmt.Println("EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}

	for _, key := range []string{"*", "**", ".*", "[0]", "$", "\x00key"} {
		q, _ := json.Marshal(key)
		path := "$." + string(q)
		doc := map[string]interface{}{key: int64(7), "other": int64(8)}
		updated, e := jsonModify("JSON_SET", doc, path, int64(9))
		if e != nil {
			t.Fatal(e)
		}
		got, found, e := jsonAt(updated, path)
		if e != nil || !found || got != int64(9) {
			t.Fatal("SET lookup", key, got, found, e)
		}
		raw, _ := json.Marshal(updated)
		removed, e := JSONRemove(string(raw), path)
		if e != nil {
			t.Fatal("Remove", key, e)
		}
		var out map[string]interface{}
		if e := json.Unmarshal([]byte(removed), &out); e != nil {
			t.Fatal(e)
		}
		if _, ok := out[key]; ok {
			t.Fatal("Remove retained literal key", key)
		}
		if out["other"] != float64(8) {
			t.Fatal("Remove changed sibling", out)
		}
	}

	fmt.Println("FIX VERIFIED")
}
