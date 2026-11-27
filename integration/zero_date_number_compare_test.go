package integration

import (
	"context"
	"testing"
)

// TestZeroDateComparedWithZero pins MySQL 8.4: the number 0 compared with
// a DATE/DATETIME/TIMESTAMP column is the zero date, in WHERE (through an
// index too), IN lists and BETWEEN (MySQL's 1/0 read as true/false). d = 0 found no row through an index
// on d, and d IN (0, 20240102) compared no item as a date.
func TestZeroDateComparedWithZero(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE c0 (id INT PRIMARY KEY, d DATE, dt DATETIME, ts TIMESTAMP NULL, KEY kd (d), KEY kt (dt))")
	mustExec(t, db, ctx, "INSERT INTO c0 VALUES (1,'0000-00-00','0000-00-00 00:00:00','0000-00-00 00:00:00'),(2,'2024-01-02','2024-01-02 03:04:05','2024-01-02 03:04:05'),(3,NULL,NULL,NULL)")
	cases := []struct{ q, want string }{
		{"SELECT id, d = 0, dt = 0, ts = 0, d < 1, d <= 0, d > 0, d = 20240102, d IN (0, 20240102), d IN (0, 1), d BETWEEN 0 AND 20240101 FROM c0 ORDER BY id",
			"1|true|true|true|true|true|false|false|true|true|true;2|false|false|false|false|false|true|true|true|false|false;3|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL"},
		{"SELECT COUNT(*) FROM c0 WHERE d = 0", "1"},
		{"SELECT COUNT(*) FROM c0 WHERE dt = 0", "1"},
		{"SELECT COUNT(*) FROM c0 WHERE d IN (0, 20240102)", "2"},
		{"SELECT COUNT(*) FROM c0 WHERE d > 0", "1"},
		{"SELECT COUNT(*) FROM c0 WHERE d BETWEEN 0 AND 20240101", "1"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
