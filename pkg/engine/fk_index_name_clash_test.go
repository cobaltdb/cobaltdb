package engine

import (
	"strings"
	"testing"
)

// The index a CREATE TABLE generates for a foreign key may not take the
// name of a key defined after it (or, named after its constraint, of any
// key): MySQL's 1061. A key covering the foreign key generates none.
func TestForeignKeyIndexNameClash(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "CREATE TABLE cpar (u INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	for q, wantErr := range map[string]string{
		"CREATE TABLE f1 (id INT PRIMARY KEY, a INT, c INT, KEY a (c), FOREIGN KEY (a) REFERENCES cpar (u))":                "",
		"CREATE TABLE f2 (id INT PRIMARY KEY, a INT, c INT, FOREIGN KEY (a) REFERENCES cpar (u), KEY a (c))":                "Duplicate key name 'a'",
		"CREATE TABLE f3 (id INT PRIMARY KEY, a INT, c INT, KEY zz (c), CONSTRAINT zz FOREIGN KEY (a) REFERENCES cpar (u))": "Duplicate key name 'zz'",
		"CREATE TABLE f4 (id INT PRIMARY KEY, a INT, c INT, FOREIGN KEY (a) REFERENCES cpar (u), KEY a (a, c))":             "",
		"CREATE TABLE f5 (id INT PRIMARY KEY, a INT, c INT, CONSTRAINT zz FOREIGN KEY (a) REFERENCES cpar (u), KEY zz (a))": "",
	} {
		_, err := db.Exec(ctx, q)
		switch {
		case wantErr == "" && err != nil:
			t.Errorf("%s: %v", q, err)
		case wantErr != "" && (err == nil || !strings.Contains(err.Error(), wantErr)):
			t.Errorf("%s: err = %v, want %q", q, err, wantErr)
		}
	}
}
