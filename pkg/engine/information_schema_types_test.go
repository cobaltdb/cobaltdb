package engine

import (
	"strings"
	"testing"
)

// information_schema columns carry MySQL 8.4's types and NOT NULL flags
// whatever the rows hold: an empty result sent every column as an untyped
// nullable VARCHAR (SEQ_IN_INDEX, an INT UNSIGNED NOT NULL in MySQL), and
// SQL_PATH goes out with MySQL's NULL type.
func TestInformationSchemaColumnTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows, err := db.Query(ctx, "SELECT INDEX_NAME, SEQ_IN_INDEX, NON_UNIQUE, EXPRESSION FROM information_schema.STATISTICS WHERE TABLE_NAME = 'none'")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	var flags []string
	for _, o := range rows.ColumnOrigins() {
		if o.NotNull {
			flags = append(flags, "1")
		} else {
			flags = append(flags, "0")
		}
	}
	_ = rows.Close()
	if want := "VARCHAR(64)|INT UNSIGNED|BIGINT|DECLTEXT"; hints != want {
		t.Errorf("hints %s, want %s", hints, want)
	}
	if got, want := strings.Join(flags, ""), "0110"; got != want {
		t.Errorf("NOT NULL flags %s, want %s", got, want)
	}
	// MySQL's column lists: SCHEMATA has DEFAULT_ENCRYPTION, TRIGGERS the
	// ACTION_REFERENCE_* columns.
	got := queryRowsText(t, db, ctx, "SELECT DEFAULT_ENCRYPTION FROM information_schema.SCHEMATA LIMIT 1")
	if got != "NO" {
		t.Errorf("DEFAULT_ENCRYPTION %q, want NO", got)
	}
	execAll(t, db, ctx, "CREATE TABLE ist (a INT)", "CREATE TRIGGER istb BEFORE INSERT ON ist FOR EACH ROW SET NEW.a = 1")
	got = queryRowsText(t, db, ctx, "SELECT ACTION_REFERENCE_OLD_ROW, ACTION_REFERENCE_NEW_ROW, ACTION_TIMING FROM information_schema.TRIGGERS WHERE TRIGGER_NAME = 'istb'")
	if want := "OLD,NEW,BEFORE"; got != want {
		t.Errorf("TRIGGERS %q, want %q", got, want)
	}
}
