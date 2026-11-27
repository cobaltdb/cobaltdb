package protocol

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// Errors of INSERTs through views and of INSERT ... SELECT carry MySQL
// 8.4's codes and texts (view names qualified by the session database).
func TestViewInsertErrorCodes(t *testing.T) {
	cases := []struct {
		err  error
		code uint16
		msg  string
	}{
		{&catalog.ErrNoDefaultValue{Column: "c", View: "v1"}, 1423, "Field of view 'dfx.v1' underlying table doesn't have a default value"},
		{&catalog.ErrNoDefaultValue{Column: "c"}, 1364, "Field 'c' doesn't have a default value"},
		{errors.New("Can not insert into join view 'v1' without fields list"), 1394, "Can not insert into join view 'dfx.v1' without fields list"},
		{fmt.Errorf("INSERT...SELECT failed: %w", errors.New("Unknown column 'zz' in 'field list'")), 1054, "Unknown column 'zz' in 'field list'"},
	}
	for _, c := range cases {
		if code, msg := mysqlErrorText(c.err, "dfx"); code != c.code || msg != c.msg {
			t.Errorf("%v: got %d %q, want %d %q", c.err, code, msg, c.code, c.msg)
		}
	}
}
