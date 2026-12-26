package protocol

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// Duplicate-key errors went out as "UNIQUE constraint failed: code";
// clients read the key name from MySQL's wording (Prisma's P2002 target).
func TestMySQLDuplicateEntryMessage(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"UNIQUE constraint failed: code (duplicate value 'm')", "Duplicate entry 'm' for key 'code'"},
		{"UNIQUE constraint failed: duplicate primary key value '7'", "Duplicate entry '7' for key 'PRIMARY'"},
		{"UNIQUE constraint failed: duplicate value 'x' in index users_email", "Duplicate entry 'x' for key 'users_email'"},
		{"commit conflict: UNIQUE constraint failed: index users_email", "Duplicate entry '' for key 'users_email'"},
		{"duplicate entry '3' for key 'PRIMARY'", "Duplicate entry '3' for key 'PRIMARY'"},
		{"Duplicate entry 'a' for key 't.k'", "Duplicate entry 'a' for key 't.k'"},
	} {
		if got := mysqlDuplicateEntryMessage(tc.in); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.in, got, tc.want)
		}
	}
}

// Errors the engine words like MySQL get MySQL's codes: integer overflow
// (1690), an invalid ENUM value (1265), a negative UNSIGNED value (1264).
func TestMySQLErrorCodesForTypeErrors(t *testing.T) {
	for _, tc := range []struct {
		msg   string
		code  uint16
		state string
	}{
		{"BIGINT value is out of range in '(9223372036854775807 + 1)'", 1690, "22003"},
		{"column 's': Data truncated for column 's'", 1265, "01000"},
		{"Out of range value for column 'u'", 1264, "22003"},
		{"Operand should contain 2 column(s)", 1241, "21000"},
		{"column 'd': incorrect date value: '2024-02-30'", 1292, "22007"},
		{"Result consisted of more than one row", 1172, "42000"},
		{"Undeclared variable: x", 1327, "42000"},
		{"No data - zero rows fetched, selected, or processed", 1329, "02000"},
		{"Case not found for CASE statement", 1339, "20000"},
		{"Column 'a' has a generated column dependency.", 3108, "HY000"},
		{"Duplicate key name 'uq'", 1061, "42000"},
		{"Unknown table 'nope': table not found", 1051, "42S02"},
		{"Key 'nope' doesn't exist in table 'ri'", 1176, "42000"},
		{"Cannot truncate a table referenced in a foreign key constraint (`tc`, CONSTRAINT `fk`)", 1701, "42000"},
		{"View's SELECT contains a variable or parameter", 1351, "HY000"},
		{"Expression of functional index 'k2' contains a disallowed function.", 3758, "HY000"},
		{"Incorrect datetime value: 'x' for function str_to_date", 1411, "HY000"},
		{"Incorrect string value: ''GG'' for function unhex", 1411, "HY000"},
		{"error in derived table 't': table 'nosuch' not found", 1146, "42S02"},
		{"Incorrect integer value: '-(1)' for function inet_ntoa", 1411, "HY000"},
		{"Incorrect string value: 'unhex('0102')' for function inet6_ntoa", 1411, "HY000"},
		{"Truncated incorrect time value: 'x'", 1292, "22007"},
		{"Incorrect DECIMAL value: '0' for column '' at row -1", 1366, "HY000"},
		{"parse error: Illegal double '1e400' value found during parsing", 1367, "22007"},
	} {
		code := mysqlErrorCode(errors.New(tc.msg))
		if code != tc.code || mysqlSQLState(code) != tc.state {
			t.Errorf("%q -> %d/%s, want %d/%s", tc.msg, code, mysqlSQLState(code), tc.code, tc.state)
		}
	}
}

func TestMySQLNotNullMessage(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"NOT NULL constraint failed: column 'qty' cannot be null", "Column 'qty' cannot be null"},
		{"Column 'qty' cannot be null", "Column 'qty' cannot be null"},
		{"NOT NULL constraint failed", "NOT NULL constraint failed"},
	} {
		if got := mysqlNotNullMessage(tc.in); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.in, got, tc.want)
		}
	}
	if code := mysqlErrorCode(errors.New("NOT NULL constraint failed: column 'qty' cannot be null")); code != 1048 {
		t.Errorf("code %d, want 1048", code)
	}
}

func TestMySQLForeignKeyMessages(t *testing.T) {
	child := &catalog.ForeignKeyError{Table: "o1", Constraint: "o1_ibfk_1",
		FK: catalog.ForeignKeyDef{Columns: []string{"cid"}, ReferencedTable: "c1", ReferencedColumns: []string{"id"}, OnDelete: "CASCADE", OnUpdate: "NO ACTION"}}
	if got, want := child.MySQLMessage("t5"), "Cannot add or update a child row: a foreign key constraint fails (`t5`.`o1`, CONSTRAINT `o1_ibfk_1` FOREIGN KEY (`cid`) REFERENCES `c1` (`id`) ON DELETE CASCADE)"; got != want {
		t.Errorf("child:\n got %s\nwant %s", got, want)
	}
	parent := &catalog.ForeignKeyError{Parent: true, Table: "o1", Constraint: "fk_k",
		FK: catalog.ForeignKeyDef{Columns: []string{"a", "b"}, ReferencedTable: "p", ReferencedColumns: []string{"x", "y"}}}
	if got, want := parent.MySQLMessage("app"), "Cannot delete or update a parent row: a foreign key constraint fails (`app`.`o1`, CONSTRAINT `fk_k` FOREIGN KEY (`a`, `b`) REFERENCES `p` (`x`, `y`))"; got != want {
		t.Errorf("parent:\n got %s\nwant %s", got, want)
	}
	if mysqlErrorCode(parent) != 1451 || mysqlErrorCode(child) != 1452 {
		t.Errorf("codes %d %d", mysqlErrorCode(parent), mysqlErrorCode(child))
	}
}

// Row lock waits report InnoDB's codes: a deadlock is 1213 and a lock
// wait timeout 1205 (also when wrapped by the statement path).
func TestMySQLErrorCodesForRowLocks(t *testing.T) {
	if code := mysqlErrorCode(catalog.ErrDeadlock); code != 1213 {
		t.Errorf("deadlock -> %d, want 1213", code)
	}
	wrapped := fmt.Errorf("update: %w", catalog.ErrLockWaitTimeout)
	if code := mysqlErrorCode(wrapped); code != 1205 || mysqlSQLState(code) != "HY000" {
		t.Errorf("lock wait timeout -> %d/%s, want 1205/HY000", code, mysqlSQLState(code))
	}
}

// A DATE/DATETIME value a column refuses is MySQL's 1292 with its wording.
func TestMySQLIncorrectTemporalMessage(t *testing.T) {
	if got := sanitizeMySQLError(fmt.Errorf("Duplicate entry '1' for key '__tmp3__tt.PRIMARY'")); got != "Duplicate entry '1' for key 'tt.PRIMARY'" {
		t.Errorf("temporary table name in message = %q", got)
	}
	if got := mysqlStandardMessage(1051, "Unknown table 'a'", "db"); got != "Unknown table 'db.a'" {
		t.Errorf("1051 message = %q", got)
	}
	if got := mysqlStandardMessage(1265, "column 's': Data truncated for column 's'", "db"); got != "Data truncated for column 's' at row 1" {
		t.Errorf("1265 message = %q", got)
	}
	for _, tc := range []struct{ in, want string }{
		{"column 'd': incorrect date value: '2024-02-30'", "Incorrect date value: '2024-02-30' for column 'd' at row 1"},
		{"column 'b': incorrect datetime value: '2024-01-01 25:00:00'", "Incorrect datetime value: '2024-01-01 25:00:00' for column 'b' at row 1"},
	} {
		if got := mysqlStandardMessage(1292, tc.in, "db"); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.in, got, tc.want)
		}
	}
}

// MySQL's 1701 names the referencing table with its schema.
func TestMySQLTruncateForeignKeyMessage(t *testing.T) {
	in := "Cannot truncate a table referenced in a foreign key constraint (`c`, CONSTRAINT `c_ibfk_1`)"
	want := "Cannot truncate a table referenced in a foreign key constraint (`dfx`.`c`, CONSTRAINT `c_ibfk_1`)"
	if got := mysqlStandardMessage(1701, in, "dfx"); got != want {
		t.Errorf("1701 message = %q", got)
	}
	if got := mysqlStandardMessage(1701, want, "dfx"); got != want {
		t.Errorf("qualified 1701 message = %q", got)
	}
}
