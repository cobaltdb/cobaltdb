package engine

import "testing"

// TestRecordsInfo: multi-row INSERT/REPLACE, INSERT ... SELECT, ALTER
// TABLE, CREATE/DROP INDEX and CREATE TABLE ... SELECT carry MySQL's
// record and duplicate counts; an ALTER MySQL runs by copying reports the
// rows copied, TRUNCATE none.
func TestRecordsInfo(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE r1 (id INT PRIMARY KEY, v INT)", "INSERT INTO r1 VALUES (1, 1), (2, 2)")
	for _, c := range []struct {
		sql                      string
		affected, records, dupes int64
		info                     bool
	}{
		{"INSERT INTO r1 VALUES (9, 9)", 1, 0, 0, false},
		{"INSERT IGNORE INTO r1 VALUES (1, 1), (3, 3)", 1, 2, 1, true},
		{"REPLACE INTO r1 VALUES (1, 5), (4, 4)", 3, 2, 1, true},
		{"INSERT INTO r1 VALUES (5, 5), (2, 9) ON DUPLICATE KEY UPDATE v = VALUES(v)", 3, 2, 1, true},
		{"INSERT INTO r1 SELECT id + 10, v FROM r1", 6, 6, 0, true},
		{"INSERT IGNORE INTO r1 SELECT id, v FROM r1", 0, 12, 12, true},
		{"REPLACE INTO r1 SELECT id, v + 1 FROM r1 WHERE id < 3", 4, 2, 2, true},
		{"ALTER TABLE r1 ADD COLUMN w INT", 0, 0, 0, true},
		{"ALTER TABLE r1 MODIFY w BIGINT", 12, 12, 0, true},
		{"ALTER TABLE r1 RENAME TO r1b", 0, 0, 0, false},
		{"ALTER TABLE r1b RENAME TO r1, ADD COLUMN z INT", 0, 0, 0, true},
		{"CREATE INDEX ix ON r1 (v)", 0, 0, 0, true},
		{"DROP INDEX ix ON r1", 0, 0, 0, true},
		{"CREATE TABLE r2 AS SELECT * FROM r1", 12, 12, 0, true},
		{"CREATE TABLE IF NOT EXISTS r2 AS SELECT * FROM r1", 0, 0, 0, false},
		{"TRUNCATE TABLE r2", 0, 0, 0, false},
	} {
		res, err := db.Exec(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		records, dupes, info := res.RecordsInfo()
		if res.RowsAffected != c.affected || records != c.records || dupes != c.dupes || info != c.info {
			t.Errorf("%s: affected %d, info %v %d/%d; want %d, %v %d/%d", c.sql, res.RowsAffected, info, records, dupes,
				c.affected, c.info, c.records, c.dupes)
		}
	}
}

// TestVirtualColumnAlterCopies: whether an ALTER adding or dropping a
// VIRTUAL column copies the table follows MySQL 8.4 (checked against it
// for a table with two rows): INPLACE takes non-unique indexes and CHECKs
// needing no validation next to it, INSTANT column defaults and
// visibility; a dropped indexed column, a VIRTUAL column dropped while
// ordinary ones are only added, and table options copy.
func TestVirtualColumnAlterCopies(t *testing.T) {
	for _, c := range []struct {
		actions string
		copies  bool
	}{
		{"DROP CHECK ck, DROP COLUMN gen", false},
		{"ADD CONSTRAINT c2 CHECK (q > 0) NOT ENFORCED, DROP COLUMN gen", false},
		{"ALTER CHECK ck NOT ENFORCED, DROP COLUMN gen", false},
		{"ADD INDEX (q), DROP COLUMN gen", false},
		{"DROP INDEX iq, DROP COLUMN gen", false},
		{"DROP INDEX us, DROP COLUMN gen", true},
		{"ADD UNIQUE INDEX (q), DROP COLUMN gen", true},
		{"COMMENT 'x', DROP COLUMN gen", true},
		{"RENAME INDEX iq TO iq2, DROP COLUMN gen", true},
		{"ADD z INT, DROP COLUMN gen", true},
		{"ADD z INT AS (q) VIRTUAL, ADD y INT", false},
		{"ADD INDEX (q), ADD z INT AS (q) VIRTUAL, ADD y INT", true},
		{"ALTER s SET DEFAULT 'a', DROP COLUMN gen", false},
		{"ALTER s SET INVISIBLE, DROP COLUMN gen", false},
		{"RENAME COLUMN s TO s2, DROP COLUMN gen", true},
		{"DROP COLUMN s, DROP COLUMN gen", true},
		{"ADD y INT, DROP COLUMN t, DROP COLUMN gen", false},
	} {
		db, ctx := mysqlWriteSession(t)
		execAll(t, db, ctx, "CREATE TABLE vv (id INT PRIMARY KEY, q INT, s VARCHAR(9), t INT, gen INT AS (id * 2) VIRTUAL, "+
			"CONSTRAINT ck CHECK (q > 0), KEY iq (q), UNIQUE KEY us (s))", "INSERT INTO vv (id, q) VALUES (1, 1), (2, 2)")
		res, err := db.Exec(ctx, "ALTER TABLE vv "+c.actions)
		if err != nil {
			t.Fatalf("%s: %v", c.actions, err)
		}
		if records, _, _ := res.RecordsInfo(); (records == 2) != c.copies {
			t.Errorf("%s: %d records, want copies %v", c.actions, records, c.copies)
		}
		db.Close()
	}
}
