package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// WEEK(date) without a mode uses the session's @@default_week_format, as
// in MySQL (it always used mode 0); YEARWEEK(date) keeps mode 0.
// VALIDATE_PASSWORD_STRENGTH is 0 without the validate_password
// component.
func TestDefaultWeekFormatAndPasswordStrength(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	if got := rowsToStr(t, db, ctx, "SELECT WEEK('2000-01-02'), WEEK('2020-12-31')"); got != "1|52" {
		t.Errorf("mode 0: %q", got)
	}
	mustExec(t, db, ctx, "SET default_week_format = 1")
	if got := rowsToStr(t, db, ctx, "SELECT WEEK('2000-01-02'), WEEK('2020-12-31'), WEEK('2020-12-31', 0), YEARWEEK('2020-12-31')"); got != "0|53|52|202052" {
		t.Errorf("default_week_format 1: %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT VALIDATE_PASSWORD_STRENGTH('abc'), VALIDATE_PASSWORD_STRENGTH(NULL)"); got != "0|NULL" {
		t.Errorf("VALIDATE_PASSWORD_STRENGTH: %q", got)
	}
}
