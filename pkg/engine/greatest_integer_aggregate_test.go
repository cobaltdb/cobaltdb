package engine

import (
	"strings"
	"testing"
)

// GREATEST/LEAST of integers are integers to AVG and SUM: AVG(GREATEST(3,
// 0)) is the DECIMAL 3.0000 and SUM of them a DECIMAL of scale 0, as in
// MySQL (they were a DOUBLE 3 and a BIGINT).
func TestGreatestIntegerAggregates(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE gia (id INT PRIMARY KEY)", "INSERT INTO gia VALUES (1)")
	rows, err := db.Query(ctx, "SELECT AVG(GREATEST(3, 0)), SUM(GREATEST(3, 0)), AVG(LEAST(id, 2)) FROM gia")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	got := strings.Join(rows.ColumnTypeHints(), ",")
	_ = rows.Close()
	if !strings.HasPrefix(got, "DECIMAL(") || strings.Count(got, "DECIMAL(") != 3 || !strings.Contains(got, ",4)") {
		t.Errorf("hints %s, want DECIMAL scale 4, 0, 4", got)
	}
}
