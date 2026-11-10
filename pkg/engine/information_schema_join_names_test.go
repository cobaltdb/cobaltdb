package engine

import (
	"context"
	"strings"
	"testing"
)

// MySQL names information_schema columns as defined (UPPER CASE) however
// a query writes them; joins of information_schema tables named them as
// written (`k.column_name, c.update_rule` gave column_name/update_rule),
// so code reading the result by MySQL's names (PrestaShop's foreign key
// reads) found nothing.
func TestInformationSchemaJoinColumnNames(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE ta (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]string{
		"SELECT k.column_name, c.update_rule FROM information_schema.key_column_usage k LEFT JOIN information_schema.referential_constraints c ON c.constraint_name = k.constraint_name WHERE k.table_name = 'ta'": "COLUMN_NAME,UPDATE_RULE",
		"SELECT table_name, Table_Type FROM information_schema.tables WHERE table_name = 'ta'":                                                                                                                     "TABLE_NAME,TABLE_TYPE",
		"SELECT t.table_name AS tn, t.engine FROM information_schema.tables t WHERE t.table_name = 'ta'":                                                                                                           "tn,ENGINE",
		"SELECT ta.id FROM ta JOIN information_schema.tables t ON t.table_name = 'ta'":                                                                                                                             "id",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := strings.Join(rows.Columns(), ","); got != want {
			t.Errorf("%s: columns %s, want %s", q, got, want)
		}
		rows.Close()
	}
}
