package integration

import "testing"

// A literal DEFAULT the column cannot hold was accepted (DATE DEFAULT
// '1962-03-32', INT DEFAULT 'abc'); MySQL refuses it with 1067 in every
// sql_mode. Zero dates stay allowed (older schemas declare them).
// mysql-test/t/type_datetime.
func TestInvalidColumnDefaults(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, sql := range []string{
		"CREATE TABLE x1 (d DATE DEFAULT 'abc')",
		"CREATE TABLE x2 (d DATE DEFAULT '1962-03-32 23:33:34')",
		"CREATE TABLE x4 (n INT DEFAULT 'abc')",
		"CREATE TABLE x5 (d DATETIME DEFAULT '2024-02-30')",
		"CREATE TABLE x6 (e ENUM('a','b') DEFAULT 'c')",
		"CREATE TABLE x7 (v VARCHAR(3) DEFAULT 'abcd')",
	} {
		if _, err := db.Exec(ctx, sql); err == nil {
			t.Errorf("%s was accepted", sql)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE ok2 (a INT DEFAULT '7', b DECIMAL(5,2) DEFAULT '1.5', c DATE DEFAULT '2024-1-2', d VARCHAR(5) DEFAULT 'ab', e ENUM('x','y') DEFAULT 'Y', f DATETIME DEFAULT '2024-01-01 10:00:00', g DOUBLE DEFAULT 1e3, h BIT(3) DEFAULT b'101', k DATE DEFAULT '0000-00-00', m DATETIME DEFAULT '0000-00-00 00:00:00')")
	mustExec(t, db, ctx, "CREATE TABLE m2 (a INT)")
	for _, sql := range []string{
		"ALTER TABLE m2 ADD COLUMN d DATE DEFAULT '2024-13-01'",
		"ALTER TABLE m2 ALTER COLUMN a SET DEFAULT 'x'",
		"ALTER TABLE m2 MODIFY a INT DEFAULT 'q'",
	} {
		if _, err := db.Exec(ctx, sql); err == nil {
			t.Errorf("%s was accepted", sql)
		}
	}
}
