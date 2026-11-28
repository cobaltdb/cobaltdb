package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// SET NAMES cs sets collation_connection to cs's default collation, and
// a string literal's COLLATION()/CHARSET() is the connection's, as in
// MySQL 8.4. SET NAMES utf8 reported utf8 and the server's collation,
// SET NAMES utf8mb3/binary/ascii kept the server's collation (so 'a' =
// 'A' was true after SET NAMES binary), and COLLATION('x') always read
// the server's collation.
func TestSetNamesConnectionCollation(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{DefaultCollation: "utf8mb4_0900_ai_ci"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	const sel = "SELECT @@character_set_client, @@character_set_connection, @@collation_connection, COLLATION('x'), CHARSET('x'), IF('a' = 'A', 1, 0)"
	for names, want := range map[string]string{
		"utf8":                         "utf8mb3|utf8mb3|utf8mb3_general_ci|utf8mb3_general_ci|utf8mb3|1",
		"utf8mb3":                      "utf8mb3|utf8mb3|utf8mb3_general_ci|utf8mb3_general_ci|utf8mb3|1",
		"binary":                       "binary|binary|binary|binary|binary|0",
		"ascii":                        "ascii|ascii|ascii_general_ci|ascii_general_ci|ascii|1",
		"latin1":                       "latin1|latin1|latin1_swedish_ci|latin1_swedish_ci|latin1|1",
		"utf8 COLLATE utf8_unicode_ci": "utf8mb3|utf8mb3|utf8mb3_unicode_ci|utf8mb3_unicode_ci|utf8mb3|1",
		"utf8mb4 COLLATE utf8mb4_bin":  "utf8mb4|utf8mb4|utf8mb4_bin|utf8mb4_bin|utf8mb4|0",
	} {
		mustExec(t, db, ctx, "SET NAMES "+names)
		if got := rowsToStr(t, db, ctx, sel); got != want {
			t.Errorf("SET NAMES %s: %s, want %s", names, got, want)
		}
	}
	mustExec(t, db, ctx, "SET collation_connection = utf8_bin")
	if got, want := rowsToStr(t, db, ctx, "SELECT @@collation_connection, COLLATION('x'), IF('a' = 'A', 1, 0)"), "utf8mb3_bin|utf8mb3_bin|0"; got != want {
		t.Errorf("SET collation_connection = utf8_bin: %s, want %s", got, want)
	}
}

// MySQL gives its formatting and hashing functions (HEX, MD5, TO_BASE64,
// DATE_FORMAT, MONTHNAME, ...), CAST AS CHAR and strings built from
// numbers (CONCAT(n) of an INT column) the connection's collation, so
// under a _ci connection HEX(b) = LOWER(HEX(b)) and MONTHNAME(d) =
// 'JANUARY' hold even over a utf8mb4_bin column. They compared byte-wise
// and COLLATION() reported utf8mb4_bin; system functions (UUID(),
// DATABASE()) are utf8mb3 and temporal or binary results binary.
func TestFunctionResultsTakeConnectionCollation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
	mustExec(t, db, ctx, "CREATE TABLE fc (b VARCHAR(10) COLLATE utf8mb4_bin, n INT, d DATE)")
	mustExec(t, db, ctx, "INSERT INTO fc VALUES ('Mw==', 3, '2024-01-01')")
	const sel = "SELECT COLLATION(MD5(b)), COLLATION(HEX(b)), COLLATION(DATE_FORMAT(d, '%Y')), COLLATION(CONCAT(n)), " +
		"COLLATION(LOWER(b)), COLLATION(CAST(b AS CHAR)), COERCIBILITY(HEX(b)), " +
		"IF(HEX(b) = LOWER(HEX(b)), 1, 0), IF(MONTHNAME(d) = 'JANUARY', 1, 0), IF(TO_BASE64(n) = 'MW==', 1, 0), " +
		"IF(CONCAT(n, 'A') = '3a', 1, 0), IF(CAST(b AS CHAR) = 'MW==', 1, 0), IF(b = 'mw==', 1, 0), " +
		"GREATEST('abcabc', TO_BASE64(3)) FROM fc"
	const want = "utf8mb4_general_ci|utf8mb4_general_ci|utf8mb4_general_ci|utf8mb4_general_ci|" +
		"utf8mb4_bin|utf8mb4_general_ci|4|1|1|1|1|1|0|Mw=="
	if got := rowsToStr(t, db, ctx, sel); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	const fixed = "SELECT COLLATION(UUID()), COLLATION(NOW()), COLLATION(COMPRESS('a')), COLLATION(CONCAT(NULL)), COERCIBILITY(SEC_TO_TIME(3))"
	if got, want := rowsToStr(t, db, ctx, fixed), "utf8mb3_general_ci|binary|binary|binary|5"; got != want {
		t.Errorf("fixed collations %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_bin")
	if got, want := rowsToStr(t, db, ctx, "SELECT IF(HEX(b) = LOWER(HEX(b)), 1, 0), COLLATION(MD5(n)) FROM fc"), "0|utf8mb4_bin"; got != want {
		t.Errorf("under utf8mb4_bin: %s, want %s", got, want)
	}
}
