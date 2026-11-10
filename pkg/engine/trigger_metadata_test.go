package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// information_schema.TRIGGERS (and SHOW TRIGGERS) reported CREATED
// 1970-01-01, ACTION_ORDER as a position among all triggers, an empty
// SQL_MODE and utf8mb4_bin collations. Triggers now keep their creation
// time (persisted), ACTION_ORDER counts a table's triggers of one timing
// and event in creation order, as in MySQL.
func TestTriggerMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tg.db")
	ctx := context.Background()
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE tt (a INT)",
		"CREATE TABLE tu (a INT)",
		"CREATE TRIGGER tg1 BEFORE INSERT ON tt FOR EACH ROW SET NEW.a = 1",
		"CREATE TRIGGER tg2 BEFORE INSERT ON tt FOR EACH ROW SET NEW.a = NEW.a + 1",
		"CREATE TRIGGER tg3 AFTER INSERT ON tt FOR EACH ROW INSERT INTO tu VALUES (NEW.a)",
		"CREATE TRIGGER tg4 BEFORE INSERT ON tu FOR EACH ROW SET NEW.a = NEW.a * 10",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(ctx, "SELECT TRIGGER_NAME, ACTION_ORDER, CREATED, SQL_MODE FROM information_schema.TRIGGERS ORDER BY TRIGGER_NAME")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var orders []string
	for rows.Next() {
		var name, created, mode string
		var order int64
		if err := rows.Scan(&name, &order, &created, &mode); err != nil {
			t.Fatal(err)
		}
		orders = append(orders, name+":"+string(rune('0'+order)))
		ts, err := time.Parse("2006-01-02 15:04:05.00", created)
		if err != nil || time.Since(ts) > time.Hour {
			t.Errorf("%s CREATED = %q", name, created)
		}
		if !strings.Contains(mode, "STRICT_TRANS_TABLES") {
			t.Errorf("%s SQL_MODE = %q", name, mode)
		}
	}
	if got := strings.Join(orders, ","); got != "tg1:1,tg2:2,tg3:1,tg4:1" {
		t.Errorf("ACTION_ORDER: %s", got)
	}
}
