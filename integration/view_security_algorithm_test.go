package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestViewSecurityAndAlgorithm pins MySQL 8.4: SHOW CREATE VIEW and
// information_schema.VIEWS report the view's own ALGORITHM and SQL
// SECURITY (always UNDEFINED / DEFINER before, so a dump of an INVOKER view
// ran with its definer's privileges in MySQL), also through mysqldump's
// executable comments.
func TestViewSecurityAndAlgorithm(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE vb (id INT)")
	mustExec(t, db, ctx, "CREATE ALGORITHM=TEMPTABLE SQL SECURITY INVOKER VIEW vv AS SELECT id FROM vb")
	mustExec(t, db, ctx, "CREATE OR REPLACE ALGORITHM=MERGE VIEW vm AS SELECT id FROM vb")
	mustExec(t, db, ctx, "/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50013 DEFINER=`root`@`localhost` SQL SECURITY INVOKER */ /*!50001 VIEW `vd` AS select `vb`.`id` AS `id` from `vb` */")
	for view, want := range map[string]string{
		"vv": "CREATE ALGORITHM=TEMPTABLE DEFINER=`root`@`localhost` SQL SECURITY INVOKER VIEW `vv`",
		"vm": "CREATE ALGORITHM=MERGE DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW `vm`",
		"vd": "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY INVOKER VIEW `vd`",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE VIEW "+view); !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE VIEW %s = %s, want %s", view, got, want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, SECURITY_TYPE FROM information_schema.VIEWS ORDER BY 1"); got != "vd|INVOKER;vm|DEFINER;vv|INVOKER" {
		t.Errorf("VIEWS.SECURITY_TYPE = %s", got)
	}
}
