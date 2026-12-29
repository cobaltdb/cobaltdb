package engine

import "testing"

// AVG of a product whose declared scale passes 30 (a DECIMAL(65,30)
// times a literal with two decimals) divides at scale 30, as MySQL's
// type of the product has: its digits stopped at the sum's.
func TestAverageScaleCappedAtThirty(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE dav (id INT PRIMARY KEY, d DECIMAL(65,30), e DECIMAL(18,9))",
		"INSERT INTO dav VALUES (1, 9398.415615398415606, 143.9357535), (2, -5.84000000584, 143.9357535), (3, -51.9000000519, 143.9357535)")
	got := queryRowsText(t, db, ctx, "SELECT AVG((e + d) * (0.07 - 1.5)) FROM dav")
	if got != "-4658.216837484055372193333333333333333333" { // shown at scale 30
		t.Errorf("AVG = %s", got)
	}
}
