package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Schema introspection as MySQL 8.4 reports it: a CURRENT_TIMESTAMP
// default read "CURRENT_TIMESTAMP()" without EXTRA DEFAULT_GENERATED, a
// DECIMAL(8,2) default 1.5 read "1.5" (MySQL: 1.50), and SHOW INDEX had 7
// of MySQL's 15 columns. ORM schema diffs compare these values.
func TestShowColumnsAndIndexMatchMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s1 (id INT PRIMARY KEY AUTO_INCREMENT, price DECIMAL(8,2) DEFAULT 1.5, c DATETIME DEFAULT CURRENT_TIMESTAMP, u TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6), n INT DEFAULT 3, s VARCHAR(5) DEFAULT 'ab', b TINYINT(1) DEFAULT 1, KEY ix (s))")
	want := "id|int|NO|PRI|NULL|auto_increment;" +
		"price|decimal(8,2)|YES||1.50|;" +
		"c|datetime|YES||CURRENT_TIMESTAMP|DEFAULT_GENERATED;" +
		"u|timestamp(6)|NO||CURRENT_TIMESTAMP(6)|DEFAULT_GENERATED on update CURRENT_TIMESTAMP(6);" +
		"n|int|YES||3|;" +
		"s|varchar(5)|YES|MUL|ab|;" +
		"b|tinyint(1)|YES||1|"
	if got := rowsToStr(t, db, ctx, "SHOW COLUMNS FROM s1"); got != want {
		t.Errorf("SHOW COLUMNS:\n got  %q\n want %q", got, want)
	}
	want = "s1|0|PRIMARY|1|id|A|0|NULL|NULL||BTREE|||YES|NULL;s1|1|ix|1|s|A|0|NULL|NULL|YES|BTREE|||YES|NULL"
	if got := rowsToStr(t, db, ctx, "SHOW INDEX FROM s1"); got != want {
		t.Errorf("SHOW INDEX:\n got  %q\n want %q", got, want)
	}
}
