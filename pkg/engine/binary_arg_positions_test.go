package engine

import "testing"

// A string function is binary by the arguments MySQL 8.4 aggregates
// character sets over: a pad, search or replacement argument does not
// count, while ELT/MAKE_SET/EXPORT_SET strings do.
func TestBinaryStringByAggregatedArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CHARSET(LPAD('a', 3, 0x62)), CHARSET(REPLACE('a', 0x61, 'b')), CHARSET(NULLIF('a', 0x61)), " +
		"CHAR_LENGTH(LPAD('ß', 3, 0x62)), CHAR_LENGTH(REPLACE('ßa', 0x61, 'b')), CHARSET(ELT(1, 'a', 0x61)), " +
		"CHARSET(ELT(1, 'a', NULL)), CHARSET(EXPORT_SET(5, 'a', 0x62)), CHARSET(REPEAT(0x61, 2)), " +
		"CHARSET(SUBSTRING_INDEX('a', 0x61, 1)), CHARSET(TRIM(LEADING 'a' FROM 0x61))"
	if got, want := queryRowsText(t, db, ctx, q), "utf8mb4,utf8mb4,utf8mb4,3,2,binary,utf8mb4,binary,binary,utf8mb4,binary"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT REGEXP_REPLACE(EXPORT_SET(5, 'b', REVERSE(0x616263), ',', 3), 'a', 'x')")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if err == nil {
		t.Error("REGEXP_REPLACE of a binary EXPORT_SET: want error 3995")
	}
}
