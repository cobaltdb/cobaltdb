package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLColumnDefinitionErrors pins MySQL 8.4's refusals of column
// definitions CobaltDB accepted: two primary keys (1068; they were merged
// into one composite key), VARCHAR past its character set's limit and
// VARBINARY past 65535 (1074), FLOAT(54) (1063), DATETIME(7) (1426),
// BIT(0) (3013), BIT(65) and display widths over 255 (1439) and duplicate
// ENUM/SET members (1291), with MySQL's messages.
func TestMySQLColumnDefinitionErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct {
		q    string
		code uint16
		msg  string
	}{
		{"CREATE TABLE e1 (a INT, b INT, PRIMARY KEY (a), PRIMARY KEY (b))", 1068, "Multiple primary key defined"},
		{"CREATE TABLE e2 (a INT PRIMARY KEY, b INT PRIMARY KEY)", 1068, "Multiple primary key defined"},
		{"CREATE TABLE e3 (a INT PRIMARY KEY, b INT, PRIMARY KEY (b))", 1068, "Multiple primary key defined"},
		{"CREATE TABLE e4 (a VARCHAR(30000))", 1074, "Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead"},
		{"CREATE TABLE e5 (a VARCHAR(16384) COLLATE utf8mb4_bin)", 1074, "Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead"},
		{"CREATE TABLE e6 (a VARCHAR(21846) CHARACTER SET utf8mb3)", 1074, "Column length too big for column 'a' (max = 21845); use BLOB or TEXT instead"},
		{"CREATE TABLE e7 (a VARCHAR(70000) CHARACTER SET latin1)", 1074, "Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead"},
		{"CREATE TABLE e8 (a VARBINARY(70000))", 1074, "Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead"},
		{"CREATE TABLE e9 (a FLOAT(54))", 1063, "Incorrect column specifier for column 'a'"},
		{"CREATE TABLE e10 (a DATETIME(7))", 1426, "Too-big precision 7 specified for 'a'. Maximum is 6."},
		{"CREATE TABLE e11 (a BIT(65))", 1439, "Display width out of range for column 'a' (max = 64)"},
		{"CREATE TABLE e12 (a INT(256) UNSIGNED)", 1439, "Display width out of range for column 'a' (max = 255)"},
		{"CREATE TABLE e13 (a DOUBLE(256,2))", 1439, "Display width out of range for column 'a' (max = 255)"},
		{"CREATE TABLE e14 (a ENUM('x','y','x'))", 1291, "Column 'a' has duplicated value 'x' in ENUM"},
		{"CREATE TABLE e15 (a SET('a','b','a'))", 1291, "Column 'a' has duplicated value 'a' in SET"},
		{"CREATE TABLE e16 (a ENUM('a','A')) COLLATE utf8mb4_0900_ai_ci", 1291, "Column 'a' has duplicated value 'a' in ENUM"}, // MySQL names the first spelling
		{"CREATE TABLE e17 (a BIT(0))", 3013, "Invalid size for column 'a'."},
		{"CREATE TABLE e18 (f FLOAT AUTO_INCREMENT PRIMARY KEY)", 1063, "Incorrect column specifier for column 'f'"},
		{"CREATE TABLE e19 (d DOUBLE AUTO_INCREMENT PRIMARY KEY)", 1063, "Incorrect column specifier for column 'd'"},
		{"CREATE TABLE e20 (r REAL AUTO_INCREMENT PRIMARY KEY)", 1063, "Incorrect column specifier for column 'r'"},
		{"CREATE TABLE e21 (p DOUBLE PRECISION AUTO_INCREMENT PRIMARY KEY)", 1063, "Incorrect column specifier for column 'p'"},
		{"CREATE TABLE e22 (f FLOAT(24) AUTO_INCREMENT PRIMARY KEY)", 1063, "Incorrect column specifier for column 'f'"},
	}
	for _, c := range cases {
		_, err := db.Exec(ctx, c.q)
		if err == nil {
			t.Errorf("%s: no error, want %d", c.q, c.code)
			continue
		}
		if got := mysqlErrorCode(err); got != c.code {
			t.Errorf("%s: code %d (%v), want %d", c.q, got, err, c.code)
		}
		if _, got := mysqlErrorText(err, "db"); got != c.msg {
			t.Errorf("%s: message %q, want %q", c.q, got, c.msg)
		}
	}
	for _, q := range []string{
		"CREATE TABLE k1 (a VARCHAR(16383), b VARCHAR(30000) CHARACTER SET latin1)",
		"CREATE TABLE k2 (a VARCHAR(20000)) CHARSET=latin1",
		"CREATE TABLE k3 (a FLOAT(53), b TIME(6), c BIT(64), d TINYINT(255), e ENUM('a','A'))",
		"CREATE TABLE k4 (a INT, b INT, PRIMARY KEY (a, b))",
		"ALTER TABLE k2 ADD COLUMN c VARCHAR(20000)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}
