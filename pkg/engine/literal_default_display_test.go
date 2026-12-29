package engine

import (
	"strings"
	"testing"
)

// Literal DEFAULTs are shown as the column stores them, by SHOW CREATE
// TABLE and information_schema, and TRUE/FALSE and numeric strings are
// refused where MySQL 8.4 refuses them (1067).
func TestLiteralDefaultsShownAsStored(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE ld (id INT PRIMARY KEY, y YEAR DEFAULT 0, y2 YEAR DEFAULT TRUE, y3 YEAR DEFAULT 0x41, d DATE DEFAULT 101, t TIME DEFAULT TRUE, i INT DEFAULT 0x41, n DECIMAL(6,2) DEFAULT '  7', f FLOAT DEFAULT 20200101, b BINARY(4) DEFAULT 1.5, bt BIT(4) DEFAULT 1.5, c CHAR(5) DEFAULT 0x41, e ENUM('a','b') DEFAULT 0x41, vb VARBINARY(6) DEFAULT 101, bt2 BIT(4) DEFAULT TRUE, bt3 BIT(4) DEFAULT '', s SET('a','b') DEFAULT 0x41, dd DOUBLE DEFAULT b'101')")
	rows, err := db.Query(ctx, "SHOW CREATE TABLE ld")
	if err != nil {
		t.Fatal(err)
	}
	var name, create string
	for rows.Next() {
		if err := rows.Scan(&name, &create); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	for _, want := range []string{
		"`y` year DEFAULT '0000'", "`y2` year DEFAULT '2001'", "`y3` year DEFAULT '2065'",
		"`d` date DEFAULT '2000-01-01'", "`t` time DEFAULT '00:00:01'", "`i` int DEFAULT '65'",
		"`n` decimal(6,2) DEFAULT '7.00'", "`f` float DEFAULT '20200100'", "`b` binary(4) DEFAULT '1.5\\0'",
		"`bt` bit(4) DEFAULT b'10'", "`c` char(5) DEFAULT 'A'", "`e` enum('a','b') DEFAULT 'a'",
		"`vb` varbinary(6) DEFAULT '101'", "`bt2` bit(4) DEFAULT b'1'", "`bt3` bit(4) DEFAULT b'0'",
		"`s` set('a','b') DEFAULT 'a'", "`dd` double DEFAULT '5'",
	} {
		if !strings.Contains(create, want) {
			t.Errorf("SHOW CREATE TABLE lacks %s:\n%s", want, create)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ld' AND COLUMN_NAME IN ('y', 'b', 'vb', 'bt', 'i', 'd') ORDER BY ORDINAL_POSITION"), "0000 2000-01-01 65 0x312E35 b'10' 0x313031"; got != want {
		t.Errorf("COLUMN_DEFAULT: got %s, want %s", got, want)
	}
	for _, def := range []string{"DATE DEFAULT TRUE", "DATETIME DEFAULT FALSE", "ENUM('a','b') DEFAULT TRUE", "SET('a','b') DEFAULT TRUE", "SET('a','b') DEFAULT '1'"} {
		if _, err := db.Exec(ctx, "CREATE TABLE ldx (c "+def+")"); err == nil || !strings.Contains(err.Error(), "Invalid default value for 'c'") {
			t.Errorf("%s: got %v, want 1067", def, err)
		}
	}
}
