package engine

import (
	"strings"
	"testing"
)

// BIT_AND/BIT_OR/BIT_XOR are NOT NULL, so CREATE TABLE ... AS SELECT
// makes their columns NOT NULL DEFAULT '0' as MySQL 8.4 does.
func TestBitAggregatesAreNotNull(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE ban (id INT, g INT)",
		"CREATE TABLE ban2 AS SELECT BIT_OR(g) c, BIT_AND(g) d, BIT_XOR(g) e FROM ban",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE ban2")
	for _, c := range []string{"`c` bigint unsigned NOT NULL DEFAULT '0'", "`d` bigint unsigned NOT NULL DEFAULT '0'", "`e` bigint unsigned NOT NULL DEFAULT '0'"} {
		if !strings.Contains(got, c) {
			t.Errorf("missing %s in %s", c, got)
		}
	}
}
