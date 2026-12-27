package protocol

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Predicates (comparisons, LIKE, IN, EXISTS) are declared LONGLONG as in
// MySQL 8.4. They went out as TINYINT of length 1, which Connector/J
// (tinyInt1isBit) returns as a Boolean where MySQL gives a Long, while
// BOOLEAN columns, which it should read as Booleans, had length 4.
func TestPredicateResultsAreBigint(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	if _, err := edb.Exec(t.Context(), "CREATE TABLE o (id INT PRIMARY KEY, b BOOLEAN, t TINYINT, tu TINYINT UNSIGNED, t1u TINYINT(1) UNSIGNED, iu INT UNSIGNED)"); err != nil {
		t.Fatal(err)
	}
	if _, err := edb.Exec(t.Context(), "INSERT INTO o VALUES (1, TRUE, 2, 3, 1, 4)"); err != nil {
		t.Fatal(err)
	}
	rows, err := edb.Query(t.Context(), "SELECT 1 = 1, id > 5, 'a' LIKE 'a', id IN (1, 2), EXISTS (SELECT 1), b, t, tu, t1u, iu FROM o")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for _, d := range (&MySQLClient{}).buildColumnDefinitionsForRows(rows.Columns(), rows) {
		got = append(got, fmt.Sprintf("%#x/%d", d.typ, d.length))
	}
	// Truth values are LONGLONG of length 1; BOOLEAN and TINYINT(1) columns are TINY of length 1 (it was 4),
	// unsigned integers one shorter than signed ones, as in MySQL.
	want := "0x8/1 0x8/1 0x8/1 0x8/1 0x8/1 0x1/1 0x1/4 0x1/3 0x1/1 0x3/10"
	if g := strings.Join(got, " "); g != want {
		t.Errorf("got  %s\nwant %s", g, want)
	}
}
