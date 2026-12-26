package engine

import (
	"strings"
	"testing"
)

// MySQL 8.4's types for expressions over NULL: a choice among NULL values
// only is a NULL column, arithmetic and numeric functions of NULL are
// DOUBLE (a NULL literal is a string to them), DIV and integer functions
// BIGINT, CAST its target type. Spatial columns and expressions are its
// GEOMETRY type (they went out as BLOB).
func TestNullAndSpatialResultTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE nsp (id INT PRIMARY KEY, p POINT, g GEOMETRY)",
		"INSERT INTO nsp VALUES (1, POINT(1, 1), POINT(2, 2))")
	for q, want := range map[string]string{
		"SELECT NULL + 1, -NULL, NULL DIV 2, ABS(NULL), SUM(NULL), ROUND(NULL, 1)":                                      "DOUBLE,DOUBLE,BIGINT,DOUBLE,DOUBLE,DOUBLE",
		"SELECT IFNULL(NULL, NULL), MAX(NULL), CASE WHEN 1 THEN NULL END, NULL":                                         "NULL,NULL,NULL,NULL",
		"SELECT CAST(NULL AS YEAR), CAST(NULL AS BINARY), UNIX_TIMESTAMP(NULL)":                                         "YEAR,VARBINARY(0),BIGINT",
		"SELECT DATE_ADD(NULL, INTERVAL 1 DAY), NULL - INTERVAL 1 DAY, ADDTIME(NULL, NULL), TIMESTAMPADD(DAY, 1, NULL)": "CHAR(29),CHAR(29),CHAR(29),CHAR(29)",
		"SELECT p, g, POINT(1, 2), IFNULL(p, g) FROM nsp":                                                               "GEOMETRY,GEOMETRY,GEOMETRY,GEOMETRY",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		got := strings.Join(rows.ColumnTypeHints(), ",")
		_ = rows.Close()
		if got != want {
			t.Errorf("%s: %s, want %s", q, got, want)
		}
	}
}
