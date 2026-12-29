package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// mysqlStorageEngines are the engines a MySQL 8.4 server takes in an
// ENGINE table option (SHOW ENGINES' supported ones and their aliases).
// Tables are stored the same way whichever is named.
var mysqlStorageEngines = map[string]bool{
	"INNODB": true, "MYISAM": true, "MEMORY": true, "HEAP": true, "CSV": true,
	"ARCHIVE": true, "BLACKHOLE": true, "MRG_MYISAM": true, "MERGE": true,
	"PERFORMANCE_SCHEMA": true,
}

// checkStorageEngine refuses an ENGINE option naming an engine MySQL
// does not have (1286), as a session with NO_ENGINE_SUBSTITUTION (MySQL
// 8.4's default) does; without that mode it warns, and CREATE TABLE
// also notes the substitution (1266). Embedded calls are not checked.
func checkStorageEngine(ctx context.Context, engine, table string, create bool) error {
	sess := sessionFrom(ctx)
	if engine == "" || sess == nil || mysqlStorageEngines[strings.ToUpper(engine)] {
		return nil
	}
	unknown := fmt.Errorf("Unknown storage engine '%s'", engine) //nolint:staticcheck // MySQL's message (1286)
	for _, m := range strings.Split(sess.effectiveSQLMode(), ",") {
		if strings.EqualFold(strings.TrimSpace(m), "NO_ENGINE_SUBSTITUTION") {
			return unknown
		}
	}
	catalog.NoteWarning(unknown)
	if create {
		catalog.NoteWarning(fmt.Errorf("Using storage engine InnoDB for table '%s'", table)) //nolint:staticcheck // MySQL's message (1266)
	}
	return nil
}
