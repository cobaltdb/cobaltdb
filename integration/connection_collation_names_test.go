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
