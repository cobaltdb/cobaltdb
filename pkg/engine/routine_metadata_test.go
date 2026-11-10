package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// information_schema.ROUTINES had a third of MySQL's columns, CREATED and
// LAST_ALTERED were 1970-01-01 and the collations utf8mb4_bin; SHOW
// FUNCTION STATUS lacked MySQL 8.4's Language column. Routines now keep
// their creation time (persisted), their return type's details and
// characteristics, and the function body as written.
func TestRoutineMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.db")
	ctx := context.Background()
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE FUNCTION nm(s VARCHAR(20)) RETURNS VARCHAR(40) DETERMINISTIC READS SQL DATA RETURN CONCAT(s, s)",
		"CREATE PROCEDURE pp() SELECT 1",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var dataType, dtd, body, def, access, created string
	var charLen, octetLen int64
	if err := db.QueryRow(ctx, "SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH, DTD_IDENTIFIER, ROUTINE_DEFINITION, "+
		"IS_DETERMINISTIC, SQL_DATA_ACCESS, CREATED FROM information_schema.ROUTINES WHERE ROUTINE_NAME = 'nm'").
		Scan(&dataType, &charLen, &octetLen, &dtd, &body, &def, &access, &created); err != nil {
		t.Fatal(err)
	}
	if dataType != "varchar" || charLen != 40 || octetLen != 160 || dtd != "varchar(40)" || body != "RETURN CONCAT(s, s)" || def != "YES" || access != "READS SQL DATA" {
		t.Errorf("ROUTINES: %s %d %d %s %q %s %s", dataType, charLen, octetLen, dtd, body, def, access)
	}
	if ts, err := time.Parse("2006-01-02 15:04:05", created); err != nil || time.Since(ts) > time.Hour {
		t.Errorf("CREATED = %q after reopen", created)
	}
	rows, err := db.Query(ctx, "SHOW PROCEDURE STATUS")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if cols := strings.Join(rows.Columns(), ","); !strings.HasPrefix(cols, "Db,Name,Type,Language,Definer,Modified,Created") {
		t.Errorf("SHOW PROCEDURE STATUS columns: %s", cols)
	}
}
