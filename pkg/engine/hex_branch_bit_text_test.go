package engine

import (
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// An IF or CASE choosing a hex literal is a string: arithmetic reads the
// literal as a DOUBLE (no BIGINT UNSIGNED 1690) and a bytewise bit
// operator its bytes, as MySQL 8.4 does.
func TestChosenHexBranchArithmeticAndBits(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT IF(1, 0x41, 2) - 100, CASE WHEN 1 THEN 0x41 ELSE 0.1 END * -1, -IF(1, 0x41, 2), IF(1, 0x41, 2) DIV 2":                                          "-35,-65,-65,32",
		"SELECT HEX(IF(1, 0x41, 2) << 1), HEX(IF(0, 0x41, 2) << 1), HEX(~IF(1, 0x41, 2)), HEX(IF(1, 0x41, 2) & 0x01)":                                          "82,64,BE,01",
		"SELECT NULLIF(0x41, 'x') + 0, NULLIF(0x41, 0x42) | 0, NULLIF(0x41, 0x41) + 0, NULLIF(0x41, '10:30:00') * ' 5 '":                                       "65,65,<nil>,325",
		"SELECT CAST(NULLIF(0x41, 'x') AS DOUBLE), CAST(NULLIF(0x41, 'x') AS DECIMAL(5,1)), CAST(NULLIF(0x41, 0x41) AS DOUBLE)":                                "65,65,<nil>",
		"SELECT IF(0, 1, NULLIF(0x41, 'x')) * 2, IF(0, 1, NULLIF(0x41, 'x')) | 0, GREATEST(9223372036854775807, 1e3), GREATEST(9007199254740993, 1e0)":         "130,65,9.223372036854776e+18,9.007199254740992e+15",
		"SELECT NULLIF(IF(1, 0x41, 1e3), 12) + 0, IF(NULLIF(IF(-1, 0x41, 1e3), 12), 'y', 'n'), NULLIF(NULLIF(0x41, 1), 2) + 0, NULLIF(IF(1, 0x41, 2), 65) + 0": "65,y,65,<nil>",
		"SELECT IF(1, 0x41, 'x') | 0, HEX(IF(1, 'ab', CAST('x' AS BINARY)) | CAST('zz' AS BINARY)), IF(1, -0.75, 'x') << 0":                                    "65,7B7A,18446744073709551615",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}

// A bit operator reading only the start of a text warns 1292 (an error
// in a strict data change); an integer within 64 bits is read whole.
func TestBitOperatorTextTruncationWarns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got := queryRowsText(t, db, ctx, "SELECT '3x' | 0, ' 5 ' | 0, '18446744073709551615' | 0, BIT_COUNT('abc')"); got != "3,5,18446744073709551615,0" {
		t.Errorf("values = %q", got)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Warning,0,Truncated incorrect INTEGER value: '3x' Warning,0,Truncated incorrect INTEGER value: 'abc'"; got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE bt (i BIGINT UNSIGNED)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO bt VALUES ('5y' | 0)"); err == nil {
		t.Error("strict INSERT of '5y' | 0: want 1292")
	}
}

// FIND_IN_SET compares its elements under the collation without
// dropping trailing spaces, and FIELD of text converts the binary
// arguments it compares (3854 for one that is no UTF-8).
func TestFindInSetAndFieldCollation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci"); err != nil {
		t.Fatal(err)
	}
	q := "SELECT FIND_IN_SET(' ', ' '), FIND_IN_SET('a ', 'a'), FIND_IN_SET('a', 'a '), FIND_IN_SET('b', 'a,B '), FIND_IN_SET('a', ',A'), FIELD('a', 'a', 0xFF), FIELD(0xFF, 'a')"
	if got, want := queryRowsText(t, db, ctx, q), "1,0,0,0,2,1,0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for _, q := range []string{"SELECT FIELD('a', 0xFF)", "SELECT FIELD('a', NULL, 0x61FF62)"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		var conv *query.StringConversionError
		if !errors.As(err, &conv) {
			t.Errorf("%s: err = %v, want 3854", q, err)
		}
	}
}

// A DECIMAL bit operand is rounded half away from zero and clamped to
// BIGINT with 1292, as MySQL's val_int reads it; a string built from a
// predicate has the connection collation.
func TestDecimalBitOperandAndPredicateText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci"); err != nil {
		t.Fatal(err)
	}
	q := "SELECT (2.5 DIV 0.1) & (9223372036854775807 - 0.1), 9223372036854775806.9 | 0, 9223372036854775807.6 | 0, -2.5 | 0"
	if got, want := queryRowsText(t, db, ctx, q), "25,9223372036854775807,9223372036854775807,18446744073709551613"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Warning,0,Truncated incorrect DECIMAL value: '9223372036854775807.6'"; got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT STRCMP(' ', RIGHT(1 > 0, -1)), ' ' = LEFT(TRUE, 0), CONCAT(LOCATE(0xC3, 0xE2), 'A') = '0a'"), "0,true,false"; got != want {
		t.Errorf("predicate text: got %q, want %q", got, want)
	}
}

// ELT and MAKE_SET evaluate only the strings their first argument
// picks, and a DECIMAL integer parameter raises no 1292.
func TestChoiceFunctionsReadOnlyChosenArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT ELT(1, 'a', CAST(CONCAT('x', 1) AS JSON)), MAKE_SET(2, CAST(CONCAT('x', 1) AS JSON), 'b'), MAKE_SET(-1, 'a', NULL, 'c'), ELT(2, 'a', CAST('7z' AS SIGNED)), LEFT('abc', 1.6)"
	if got, want := queryRowsText(t, db, ctx, q), "a,b,a,c,7,ab"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Warning,0,Truncated incorrect INTEGER value: '7z'"; got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
}
