package protocol

import (
	"errors"
	"testing"
)

// A NOT NULL column of a SET NULL foreign key is MySQL's 1830.
func TestForeignKeySetNullNotNullCode(t *testing.T) {
	msg := "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'fz' SET NULL"
	if code, got := mysqlErrorText(errors.New(msg), "db"); code != 1830 || got != msg {
		t.Errorf("got %d %q", code, got)
	}
}
