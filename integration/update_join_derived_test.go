package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// UPDATE ... JOIN of a derived table or CTE could not read its columns in
// SET ("Unknown column 'newPublished'"): only base-table sources were
// selected for the SET expressions. Joomla publishes nested-set nodes with
// UPDATE t INNER JOIN (SELECT ... AS newPublished ... GROUP BY ...) AS c2
// SET state = c2.newPublished; its Smart Search indexer failed on it and
// on SHOW VARIABLES LIKE 'max_heap_table_size' returning no row. Expected
// values are MySQL 8.4's.
func TestUpdateJoinDerivedAndCTESources(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE tx (id INT PRIMARY KEY, lft INT, rgt INT, state INT)",
		"INSERT INTO tx VALUES (1, 1, 8, 1), (2, 2, 5, 0), (3, 3, 4, 1), (4, 6, 7, 2)",
		"UPDATE `tx` INNER JOIN (SELECT c2.id AS newId, CASE WHEN MIN(p2.state) > 0 THEN MAX(p2.state) ELSE MIN(p2.state) END AS `newPublished` " +
			"FROM tx AS c2 INNER JOIN tx AS p2 ON p2.lft <= c2.lft AND c2.rgt <= p2.rgt WHERE c2.id IN (1,2,3,4) GROUP BY c2.id) AS c2 " +
			"SET state = `c2`.`newPublished` WHERE id = c2.newId AND id IN (1,2,3,4)",
		"UPDATE tx t JOIN (SELECT id, state * 10 AS s10 FROM tx) d ON d.id = t.id SET t.state = d.s10 WHERE t.id = 4",
		"WITH w AS (SELECT id, 7 AS v FROM tx WHERE id = 1) UPDATE tx JOIN w ON w.id = tx.id SET tx.state = w.v",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT id, state FROM tx ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id, state interface{}
		if err := rows.Scan(&id, &state); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(id, " ", state))
	}
	rows.Close()
	if want := "1 7|2 0|3 0|4 20"; strings.Join(got, "|") != want {
		t.Errorf("states = %q, want %q", strings.Join(got, "|"), want)
	}
	var name string
	var value interface{}
	if err := db.QueryRow(ctx, "SHOW VARIABLES LIKE 'max_heap_table_size'").Scan(&name, &value); err != nil || fmt.Sprint(value) != "16777216" {
		t.Errorf("max_heap_table_size = %v, %v", value, err)
	}
}
