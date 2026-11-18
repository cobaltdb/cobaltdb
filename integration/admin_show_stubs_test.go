package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMonitoringStatements pins statements monitoring tools and admin
// GUIs send (mysqld_exporter, pt-tools, Workbench): SHOW ENGINE INNODB
// STATUS|MUTEX, SHOW PROFILES/PROFILE and information_schema.INNODB_TRX
// answer with MySQL's shapes; they failed with parse errors and 1146.
func TestMonitoringStatements(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SHOW PROFILES":            "",
		"SHOW PROFILE":             "",
		"SHOW ENGINE INNODB MUTEX": "",
		"SELECT COUNT(*) FROM information_schema.INNODB_TRX":                           "0",
		"SELECT trx_id FROM information_schema.innodb_trx WHERE trx_state = 'RUNNING'": "",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SHOW ENGINE INNODB STATUS"); !strings.HasPrefix(got, "InnoDB||") {
		t.Errorf("SHOW ENGINE INNODB STATUS = %q", got)
	}
}
