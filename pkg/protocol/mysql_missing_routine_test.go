package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// SHOW CREATE PROCEDURE/FUNCTION of a missing routine is MySQL's 1305
// without the schema (DROP and CALL name it); the procedure form was
// 1105 "procedure p not found" reworded with the schema.
func TestMissingRoutineShowCreate(t *testing.T) {
	for _, kind := range []string{"PROCEDURE", "FUNCTION"} {
		code, msg := mysqlErrorText(&engine.MissingRoutineError{Kind: kind, Name: "nosuch"}, "dfx")
		if want := kind + " nosuch does not exist"; code != 1305 || msg != want {
			t.Errorf("%s: %d %q, want 1305 %q", kind, code, msg, want)
		}
	}
}
