package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBackupToolStatements pins statements backup tools send: LOCK
// INSTANCE FOR BACKUP / UNLOCK INSTANCE (MySQL Shell's dumps) were parse
// errors; and information_schema.COLLATIONS lists the Turkish collations
// the engine implements, so tools mapping a column's collation find it.
func TestBackupToolStatements(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "LOCK INSTANCE FOR BACKUP")
	mustExec(t, db, ctx, "UNLOCK INSTANCE")
	want := "utf8mb4_tr_0900_ai_ci|265|NO PAD;utf8mb4_turkish_ci|233|PAD SPACE"
	if got := rowsToStr(t, db, ctx, "SELECT COLLATION_NAME, ID, PAD_ATTRIBUTE FROM information_schema.COLLATIONS WHERE COLLATION_NAME IN ('utf8mb4_tr_0900_ai_ci', 'utf8mb4_turkish_ci') ORDER BY 1"); got != want {
		t.Errorf("COLLATIONS = %s, want %s", got, want)
	}
}
