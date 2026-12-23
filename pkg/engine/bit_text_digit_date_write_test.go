package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Writes MySQL 8.4 converts by the value's type: text written to a BIT
// column is its bytes even when it reads as a number ('7' stores 0x37,
// too long text is 1406, all ones outside strict mode), an ENUM column
// copied into one is its position and a SET column its bit mask, and
// digit text written to a DATE/DATETIME column is read by
// str_to_datetime's rules ('12121' is 2012-12-01, '121' no date), not
// as a number (121 is 2000-01-21).
func TestBitTextAndDigitDateWrites(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	for _, q := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, e ENUM('a','b','c'), st SET('x','y'), v VARCHAR(20))",
		"INSERT INTO s VALUES (1, 'c', 'x,y', '7'), (2, 'a', 'y', '12')",
		"CREATE TABLE b (id INT AUTO_INCREMENT PRIMARY KEY, c BIT(16))",
		"INSERT INTO b (c) VALUES ('7'), (7), ('12')",
		"INSERT INTO b (c) SELECT e FROM s ORDER BY id",
		"INSERT INTO b (c) SELECT st FROM s ORDER BY id",
		"INSERT INTO b (c) SELECT v FROM s ORDER BY id",
		"CREATE TABLE d (id INT AUTO_INCREMENT PRIMARY KEY, c DATETIME, dd DATE)",
		"INSERT INTO d (c, dd) VALUES ('12121', '12121'), ('1212121', '1212121'), (121, 121), ('240229123045', '20240229')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	check := func(q, want string) {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var a, b interface{}
			if err := rows.Scan(&a, &b); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprintf("%v/%v", a, b))
		}
		if s := strings.Join(got, " "); s != want {
			t.Errorf("%s:\n got %s\nwant %s", q, s, want)
		}
	}
	check("SELECT 0, HEX(c) FROM b ORDER BY id", "0/37 0/7 0/3132 0/3 0/1 0/3 0/2 0/37 0/3132")
	check("SELECT c, dd FROM d ORDER BY id",
		"2012-12-01 00:00:00/2012-12-01 2012-12-12 01:00:00/2012-12-12 2000-01-21 00:00:00/2000-01-21 2024-02-29 12:30:45/2024-02-29")
	for q, want := range map[string]string{
		"INSERT INTO b (c) VALUES ('abc')":             "too long",
		"INSERT INTO d (c) VALUES ('121')":             "incorrect datetime value",
		"INSERT INTO d (dd) VALUES ('1212')":           "incorrect date value",
		"INSERT INTO d (c) VALUES ('202402291230451')": "incorrect datetime value",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	if _, err := db.Exec(ctx, "SET SESSION sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO b (id, c) VALUES (20, 'abc')"); err != nil {
		t.Fatal(err)
	}
	check("SELECT id, HEX(c) FROM b WHERE id = 20", "20/FFFF")
}
