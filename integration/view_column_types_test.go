package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestViewColumnTypesInInformationSchema pins MySQL 8.4's view columns in
// information_schema.COLUMNS and DESCRIBE: expression columns have their
// result types (COUNT: bigint NOT NULL DEFAULT 0, SUM of a DECIMAL(8,2):
// decimal(30,2)), where they read text, and a SELECT * view lists its
// table's columns (it was missing).
func TestViewColumnTypesInInformationSchema(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE o (id INT PRIMARY KEY, cust VARCHAR(10), total DECIMAL(8,2))",
		"CREATE VIEW per_cust (customer, n, s) AS SELECT cust, COUNT(*), SUM(total) FROM o GROUP BY cust",
		"CREATE VIEW sv AS SELECT * FROM o",
	} {
		mustExec(t, db, ctx, q)
	}
	for q, want := range map[string]string{
		"SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'per_cust' ORDER BY ORDINAL_POSITION": "customer|varchar(10)|YES|NULL;n|bigint|NO|0;s|decimal(30,2)|YES|NULL",
		"SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'sv' ORDER BY ORDINAL_POSITION":                       "id|int|NO;cust|varchar(10)|YES;total|decimal(8,2)|YES",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	if got := rowsToStr(t, db, ctx, "DESCRIBE per_cust"); got != "customer|varchar(10)|YES||NULL|;n|bigint|NO||0|;s|decimal(30,2)|YES||NULL|" {
		t.Errorf("DESCRIBE per_cust = %s", got)
	}
}
