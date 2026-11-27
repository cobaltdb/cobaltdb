package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL's national character types are utf8mb3 columns (nopCommerce
// declares NVARCHAR), and utf8mb3 columns refuse characters of four bytes
// (1366; '?' in a non-strict write). Expected texts copied from MySQL 8.4.
func TestNationalCharAndUTF8MB3(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE nv (a NVARCHAR(10), b NCHAR(3), c NATIONAL VARCHAR(5), d NATIONAL CHAR(2), e NCHAR VARCHAR(4), f NVARCHAR(6) COLLATE utf8mb3_bin, g NATIONAL CHARACTER VARYING(7), h NCHAR) DEFAULT CHARSET=utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	want := "  `a` varchar(10) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL,\n" +
		"  `b` char(3) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL,\n" +
		"  `c` varchar(5) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL,\n" +
		"  `d` char(2) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL,\n" +
		"  `e` varchar(4) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL,\n" +
		"  `f` varchar(6) CHARACTER SET utf8mb3 COLLATE utf8mb3_bin DEFAULT NULL,\n" +
		"  `g` varchar(7) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL,\n" +
		"  `h` char(1) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci DEFAULT NULL\n"
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE nv"); !strings.Contains(got, want) {
		t.Errorf("SHOW CREATE TABLE nv:\n%s\nwant\n%s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE m3 (id INT PRIMARY KEY, a VARCHAR(40), b TEXT) DEFAULT CHARSET=utf8")
	for q, msg := range map[string]string{
		"INSERT INTO m3 VALUES (1, 'x😀y', 'ok')":           `Incorrect string value: '\xF0\x9F\x98\x80y' for column 'a'`,
		"INSERT INTO m3 VALUES (2, 'ok', 'abc😀😀defghijk')": `Incorrect string value: '\xF0\x9F\x98\x80\xF0\x9F...' for column 'b'`,
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: err %v, want %s", q, err, msg)
		}
	}
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO m3 VALUES (4, 'p😀q🎉r', 'z')")
	if got := rowsToStr(t, db, ctx, "SELECT a, HEX(a) FROM m3"); got != "p?q?r|703F713F72" {
		t.Errorf("non-strict utf8mb3 write: %q", got)
	}
}
