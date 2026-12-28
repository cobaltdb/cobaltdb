package engine

import (
	"strings"
	"testing"
)

// MIN/MAX of an ENUM or SET column keep its type only when grouped: MySQL
// 8.4 sends an ungrouped one as a CHAR(n) and ANY_VALUE as a VARCHAR(n),
// without the ENUM/SET flag (clients read the flag to map the column).
func TestEnumMinMaxTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE emm (id INT PRIMARY KEY, g INT, e ENUM('x','yy','z'), s SET('a','b'))")
	for q, want := range map[string]string{
		"SELECT MIN(e), MAX(s) FROM emm":                                  "CHAR(2),CHAR(3)",
		"SELECT MIN(e), MAX(s) FROM emm GROUP BY g":                       "ENUM(2),SET(3)",
		"SELECT ANY_VALUE(e) FROM emm":                                    "VARCHAR(2)",
		"SELECT MIN(DISTINCT e) FROM emm GROUP BY g":                      "ENUM(2)",
		"SELECT MIN(e), COUNT(DISTINCT id) FROM emm GROUP BY g":           "CHAR(2),BIGINT",
		"SELECT MAX(s), GROUP_CONCAT(id ORDER BY id) FROM emm GROUP BY g": "CHAR(3),LONGTEXT(4096)",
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
