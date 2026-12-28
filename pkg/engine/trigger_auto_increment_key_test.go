package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// A BEFORE INSERT trigger reads an AUTO_INCREMENT key the row leaves to
// the counter as 0, since MySQL generates it after the trigger; a key the
// trigger sets is the row's key (it was stored under the key generated
// before the trigger ran, where CHECK TABLE found it misplaced) and raises
// the counter like an explicit value.
func TestBeforeInsertTriggerAutoIncrementKey(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "t.cdb")} {
		db, err := Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		sess := NewSession()
		sess.SetSequentialUpdateSet(true)
		ctx := WithSession(context.Background(), sess)
		execAll(t, db, ctx,
			"CREATE TABLE ta (id INT AUTO_INCREMENT PRIMARY KEY, v INT)",
			"CREATE TRIGGER tb BEFORE INSERT ON ta FOR EACH ROW BEGIN SET @seen = CONCAT_WS(',', @seen, NEW.id); IF NEW.v = 9 THEN SET NEW.id = 50; END IF; END",
			"SET @seen = NULL",
			"INSERT INTO ta (v) VALUES (1), (9), (2)",
			"INSERT INTO ta VALUES (NULL, 3), (0, 4), (70, 5)",
		)
		for q, want := range map[string]string{
			"SELECT @seen":                           "0,0,0,0,0,70",
			"SELECT id, v FROM ta ORDER BY id":       "1,1 50,9 51,2 52,3 53,4 70,5",
			"SELECT v FROM ta WHERE id = 50":         "9",
			"SELECT LAST_INSERT_ID()":                "52",
			"SELECT COUNT(*) FROM ta WHERE id >= 50": "5",
		} {
			if got := queryRowsText(t, db, ctx, q); got != want {
				t.Errorf("%s %s = %s, want %s", path, q, got, want)
			}
		}
		if got := queryRowsText(t, db, ctx, "CHECK TABLE ta"); got != "dfz.ta,check,status,OK" && got != "ta,check,status,OK" && !containsOK(got) {
			t.Errorf("%s CHECK TABLE = %s", path, got)
		}
		db.Close()
	}
}

func containsOK(s string) bool {
	return len(s) >= 2 && s[len(s)-2:] == "OK"
}
