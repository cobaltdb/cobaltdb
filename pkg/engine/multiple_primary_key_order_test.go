package engine

import (
	"strings"
	"testing"
)

// A second primary key is MySQL's 1068 when its key checks reach it in
// definition order: a duplicate key name (1061) or a bad prefix (1089)
// of a key before it comes first.
func TestMultiplePrimaryKeyInKeyOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"CREATE TABLE k1 (id INT, a INT NOT NULL UNIQUE, b VARCHAR(10) KEY, d INT NOT NULL UNIQUE, KEY a (b), PRIMARY KEY (id))": "Duplicate key name 'a'",
		"CREATE TABLE k2 (id INT, a INT DEFAULT 3 KEY, c INT, KEY (c(3)), PRIMARY KEY (id))":                                     "Incorrect prefix key",
		"CREATE TABLE k3 (id INT KEY, a INT KEY)":                                                                                "Multiple primary key defined",
		"CREATE TABLE k4 (id INT KEY, KEY i (id), KEY i (id), PRIMARY KEY (id))":                                                 "Duplicate key name 'i'",
		"CREATE TABLE k6 (id INT KEY, PRIMARY KEY (id), KEY i (id), KEY i (id))":                                                 "Multiple primary key defined",
		"CREATE TABLE k7 (id INT AUTO_INCREMENT, a INT KEY, PRIMARY KEY (id))":                                                   "Multiple primary key defined",
		"CREATE TABLE k8 (id INT KEY, a INT KEY) SELECT 1 AS id, 2 AS a":                                                         "Multiple primary key defined",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %s", q, err, want)
		}
	}
}
