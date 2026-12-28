package engine

import "testing"

// information_schema's ENUM columns sort by member position, as MySQL's:
// ORDER BY ACTION_TIMING puts BEFORE first and EVENT_MANIPULATION orders
// INSERT, UPDATE, DELETE; they sorted as text. A SET target naming a
// qualified name keeps its period in 1193.
func TestInformationSchemaEnumOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE tg1 (id INT)",
		"CREATE TRIGGER a1 AFTER INSERT ON tg1 FOR EACH ROW SET @x = 1",
		"CREATE TRIGGER b1 BEFORE INSERT ON tg1 FOR EACH ROW SET @x = 1",
		"CREATE TRIGGER ad AFTER DELETE ON tg1 FOR EACH ROW SET @x = 1",
		"CREATE TRIGGER au AFTER UPDATE ON tg1 FOR EACH ROW SET @x = 1")
	if got := queryRowsText(t, db, ctx, "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_TABLE = 'tg1' ORDER BY ACTION_TIMING, EVENT_MANIPULATION"); got != "b1 a1 au ad" {
		t.Errorf("trigger order = %s, want b1 a1 au ad", got)
	}
	if _, err := db.Exec(ctx, "SET NEW.note = 1"); err == nil || err.Error() != "Unknown system variable 'NEW.note'" {
		t.Errorf("SET NEW.note: %v", err)
	}
}
