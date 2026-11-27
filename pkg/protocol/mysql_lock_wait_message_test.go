package protocol

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A row lock wait that times out is MySQL's 1205 with MySQL's text (the
// engine's names the table).
func TestLockWaitTimeoutMessage(t *testing.T) {
	err := fmt.Errorf("%w (xc)", catalog.ErrLockWaitTimeout)
	if code, msg := mysqlErrorText(err, "db"); code != 1205 || msg != "Lock wait timeout exceeded; try restarting transaction" {
		t.Errorf("got %d %q", code, msg)
	}
}
