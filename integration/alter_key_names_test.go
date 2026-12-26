package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An ALTER TABLE with several actions names its unnamed keys after the
// statement's DROP INDEX and RENAME INDEX actions, wherever they are
// written, as MySQL does: Phinx's `ADD INDEX (a, c), ADD INDEX (...), DROP
// INDEX a` gave Passbolt's folders_relations keys a_3/a_4 instead of
// MySQL's a/a_3. Foreign keys are checked once the statement's keys are in
// place, and a DROP INDEX names a key the table had before the statement.
// Expected texts and errors copied from MySQL 8.4.
func TestAlterTableKeyNamesAfterDrops(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE ixn (id INT PRIMARY KEY, a INT, b INT, c INT, KEY (a), KEY (b), KEY (a, b))",
		"ALTER TABLE ixn ADD INDEX (a, c), ADD INDEX (a, b, c), DROP INDEX a, DROP INDEX b",
		"CREATE TABLE ixn2 (id INT PRIMARY KEY, a INT, b INT, KEY (a))",
		"ALTER TABLE ixn2 ADD INDEX (b), DROP INDEX a",
		"CREATE TABLE ixn3 (id INT PRIMARY KEY, a INT, b INT, KEY (a))",
		"ALTER TABLE ixn3 ADD INDEX (a), RENAME INDEX a TO z",
		"CREATE TABLE ixn4 (id INT PRIMARY KEY, b INT, c INT, KEY (b))",
		"ALTER TABLE ixn4 ADD INDEX (c), RENAME INDEX b TO c",
		"CREATE TABLE ixp (id INT PRIMARY KEY)",
		"CREATE TABLE ixc (id INT PRIMARY KEY, pid INT, x INT, KEY pid (pid), CONSTRAINT fkx FOREIGN KEY (pid) REFERENCES ixp (id))",
		"ALTER TABLE ixc ADD INDEX (pid, x), DROP INDEX pid",
		"CREATE TABLE ixd (id INT PRIMARY KEY, pid INT, KEY pk2 (pid), CONSTRAINT fky FOREIGN KEY (pid) REFERENCES ixp (id))",
		"ALTER TABLE ixd DROP INDEX pk2, ADD INDEX (pid)",
	} {
		mustExec(t, db, ctx, q)
	}
	for table, want := range map[string]string{
		"ixn":  "  KEY `a_2` (`a`,`b`),\n  KEY `a` (`a`,`c`),\n  KEY `a_3` (`a`,`b`,`c`)\n",
		"ixn2": "  PRIMARY KEY (`id`),\n  KEY `b` (`b`)\n",
		"ixn3": "  KEY `z` (`a`),\n  KEY `a` (`a`)\n",
		"ixn4": "  KEY `c` (`b`),\n  KEY `c_2` (`c`)\n",
		"ixc":  "  PRIMARY KEY (`id`),\n  KEY `pid` (`pid`,`x`),\n  CONSTRAINT",
		"ixd":  "  PRIMARY KEY (`id`),\n  KEY `pid` (`pid`),\n  CONSTRAINT",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table); !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE %s lacks\n%s\ngot:\n%s", table, want, got)
		}
	}

	for _, c := range []struct{ setup, q, err string }{
		{"CREATE TABLE e1 (id INT PRIMARY KEY, a INT, b INT, KEY (a), KEY (b))",
			"ALTER TABLE e1 ADD INDEX (a), ADD INDEX a_2 (b), DROP INDEX b", "Duplicate key name 'a_2'"},
		{"CREATE TABLE e2 (id INT PRIMARY KEY, a INT, KEY (a))",
			"ALTER TABLE e2 ADD INDEX (a), DROP INDEX a, ADD INDEX a (id)", "Duplicate key name 'a'"},
		{"CREATE TABLE e3 (id INT PRIMARY KEY, a INT, KEY (a))",
			"ALTER TABLE e3 ADD INDEX x (a), DROP INDEX a, ADD INDEX (id), DROP INDEX x", "Can't DROP 'x'; check that column/key exists"},
		{"CREATE TABLE e4 (id INT PRIMARY KEY, a INT, KEY (a))",
			"ALTER TABLE e4 ADD INDEX (a), ADD INDEX (a), DROP INDEX a_2", "Can't DROP 'a_2'; check that column/key exists"},
		{"CREATE TABLE e5 (id INT PRIMARY KEY, pid INT, KEY pk2 (pid), CONSTRAINT fkz FOREIGN KEY (pid) REFERENCES ixp (id))",
			"ALTER TABLE e5 DROP INDEX pk2, ADD INDEX (id)", "Cannot drop index 'pk2': needed in a foreign key constraint"},
		{"", "ALTER TABLE e5 ADD INDEX (id, pid), DROP INDEX pk2", "Cannot drop index 'pk2': needed in a foreign key constraint"},
		{"", "DROP INDEX pk2 ON e5", "Cannot drop index 'pk2': needed in a foreign key constraint"},
		{"", "ALTER TABLE e5 ADD FULLTEXT (y)", "Key column 'y' doesn't exist in table"},
		{"", "CREATE FULLTEXT INDEX fy ON e5 (y)", "Key column 'y' doesn't exist in table"},
	} {
		if c.setup != "" {
			mustExec(t, db, ctx, c.setup)
		}
		_, err := db.Exec(ctx, c.q)
		if err == nil || !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: err %v, want %q", c.q, err, c.err)
		}
	}
	// The refused statements changed nothing.
	for table, want := range map[string]string{
		"e1": "  KEY `a` (`a`),\n  KEY `b` (`b`)\n",
		"e5": "  PRIMARY KEY (`id`),\n  KEY `pk2` (`pid`),\n  CONSTRAINT",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table); !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE %s lacks\n%s\ngot:\n%s", table, want, got)
		}
	}
}

// MySQL builds an ALTER TABLE's new column list before its keys: dropped
// columns go, the others are changed and added columns follow, each
// column action naming a column of the table before the statement (1091,
// 1054 otherwise), and added keys refer to the new columns. Several RENAME
// INDEX apply at once, after the DROP INDEXes. A failed ALTER TABLE leaves
// the key order and visibility as they were. Expected texts and errors
// copied from MySQL 8.4.
func TestAlterTableActionOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, c := range []struct{ q, err string }{
		{"CREATE TABLE c1 (id INT PRIMARY KEY, a INT, b INT, c INT, d INT)", ""},
		{"ALTER TABLE c1 ADD KEY (x), CHANGE d x INT", ""},
		{"ALTER TABLE c1 ADD KEY (c), DROP COLUMN c", "Key column 'c' doesn't exist in table"},
		{"ALTER TABLE c1 MODIFY a INT, RENAME COLUMN a TO y", "Unknown column 'a' in 'c1'"},
		{"ALTER TABLE c1 ADD COLUMN e INT, DROP COLUMN e", "Can't DROP 'e'; check that column/key exists"},
		{"ALTER TABLE c1 DROP COLUMN b, DROP COLUMN b", "Can't DROP 'b'; check that column/key exists"},
		{"ALTER TABLE c1 DROP COLUMN b, ADD COLUMN b BIGINT", ""},
		{"ALTER TABLE c1 ADD COLUMN a INT, RENAME COLUMN a TO z", ""},
		{"ALTER TABLE c1 ADD UNIQUE INDEX (c), ADD COLUMN f INT UNIQUE", ""},
		{"CREATE TABLE c5 (id INT PRIMARY KEY, a INT, b INT)", ""},
		{"ALTER TABLE c5 ALTER COLUMN a SET DEFAULT 1, ALTER COLUMN a SET INVISIBLE", "Unknown column 'a' in 'c5'"},
		{"ALTER TABLE c5 ALTER COLUMN b SET DEFAULT 3, DROP COLUMN b", "Unknown column 'b' in 'c5'"},
		{"ALTER TABLE c5 RENAME COLUMN b TO c, ALTER COLUMN c SET DEFAULT 4", "Unknown column 'c' in 'c5'"},
		{"CREATE TABLE c2 (id INT PRIMARY KEY, a INT, b INT, KEY ka (a), KEY kb (b))", ""},
		{"ALTER TABLE c2 RENAME INDEX ka TO kb, RENAME INDEX kb TO ka", ""},
		{"CREATE TABLE c4 (id INT PRIMARY KEY, a INT, b INT, KEY ka (a), KEY kb (b))", ""},
		{"ALTER TABLE c4 RENAME INDEX kb TO ka, DROP INDEX ka", ""},
		{"ALTER TABLE c4 ALTER INDEX ka INVISIBLE, ADD INDEX (nope)", "Key column 'nope' doesn't exist in table"},
		{"CREATE TABLE c3 (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(10), KEY (c), KEY c_2 (c))", ""},
		{"INSERT INTO c3 VALUES (1, 1, 0, 'x'), (2, 2, 0, 'y')", ""},
		{"ALTER TABLE c3 ADD COLUMN f INT UNIQUE, DROP INDEX c_2, MODIFY a BIGINT, ADD UNIQUE KEY (b)", "duplicate value '0' in index b"},
	} {
		_, err := db.Exec(ctx, c.q)
		if c.err == "" && err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		if c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)) {
			t.Errorf("%s: err %v, want %q", c.q, err, c.err)
		}
	}
	for table, want := range map[string]string{
		"c1": "  `id` int NOT NULL,\n  `z` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  `x` int DEFAULT NULL,\n  `b` bigint DEFAULT NULL,\n  `a` int DEFAULT NULL,\n  `f` int DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `c` (`c`),\n  UNIQUE KEY `f` (`f`),\n  KEY `x` (`x`)\n)",
		"c2": "  PRIMARY KEY (`id`),\n  KEY `kb` (`a`),\n  KEY `ka` (`b`)\n)",
		"c4": "  PRIMARY KEY (`id`),\n  KEY `ka` (`b`)\n)",
		"c3": "  `c` varchar(10) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `c` (`c`),\n  KEY `c_2` (`c`)\n)",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table); !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE %s lacks\n%s\ngot:\n%s", table, want, got)
		}
	}
}

// Foreign keys in ALTER TABLE as MySQL handles them: a key that serves a
// generated foreign key index replaces it and takes its name, a new
// foreign key's generated index takes the constraint's place among the
// added keys (and an existing generated index it needs moves after the
// other keys), unnamed constraints are numbered past those the statement
// drops, a dropped index another key needed is 1553 unless an added
// foreign key generates one, and DROP CHECK goes before the column changes
// it allows. Expected texts and errors copied from MySQL 8.4.
func TestAlterTableForeignKeyIndexes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, c := range []struct{ q, err string }{
		{"CREATE TABLE fkp (id INT PRIMARY KEY, u INT UNIQUE)", ""},
		{"CREATE TABLE fk1 (id INT PRIMARY KEY, a INT, b INT, c INT, d INT, FOREIGN KEY (b) REFERENCES fkp (id))", ""},
		{"ALTER TABLE fk1 ADD KEY (b, c)", ""},
		{"CREATE TABLE fk2 (id INT PRIMARY KEY, a INT, b INT, c INT, d INT, FOREIGN KEY (a) REFERENCES fkp (id))", ""},
		{"ALTER TABLE fk2 ADD KEY kb (b)", ""},
		{"ALTER TABLE fk2 ADD FOREIGN KEY (a) REFERENCES fkp (id), ADD FOREIGN KEY (c) REFERENCES fkp (id), ADD KEY (d)", ""},
		{"ALTER TABLE fk2 DROP FOREIGN KEY fk2_ibfk_1, ADD FOREIGN KEY (d) REFERENCES fkp (u)", ""},
		{"CREATE TABLE fk3 (id INT PRIMARY KEY, a INT, d INT, CONSTRAINT ck3 CHECK (a < 100), FOREIGN KEY (d) REFERENCES fkp (u))", ""},
		{"ALTER TABLE fk3 DROP INDEX d, ADD COLUMN e INT", "Cannot drop index 'd': needed in a foreign key constraint"},
		{"ALTER TABLE fk3 DROP CHECK ck3, RENAME COLUMN a TO x", ""},
		{"CREATE TABLE fk4 (id INT PRIMARY KEY, a INT, d INT, FOREIGN KEY (d) REFERENCES fkp (u))", ""},
		{"ALTER TABLE fk4 ADD CONSTRAINT fx FOREIGN KEY (d) REFERENCES fkp (id), DROP INDEX d", ""},
		{"CREATE TABLE fk5 (id INT PRIMARY KEY, a INT, b INT, d INT, FOREIGN KEY (d) REFERENCES fkp (u))", ""},
		{"ALTER TABLE fk5 DROP INDEX d, ADD CONSTRAINT fy FOREIGN KEY (b) REFERENCES fkp (id)", "Cannot drop index 'd': needed in a foreign key constraint"},
	} {
		_, err := db.Exec(ctx, c.q)
		if c.err == "" && err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		if c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)) {
			t.Errorf("%s: err %v, want %q", c.q, err, c.err)
		}
	}
	for table, want := range map[string]string{
		"fk1": "  PRIMARY KEY (`id`),\n  KEY `b` (`b`,`c`),\n  CONSTRAINT `fk1_ibfk_1` FOREIGN KEY (`b`) REFERENCES `fkp` (`id`)\n)",
		"fk2": "  PRIMARY KEY (`id`),\n  KEY `kb` (`b`),\n  KEY `a` (`a`),\n  KEY `c` (`c`),\n  KEY `d` (`d`),\n  CONSTRAINT `fk2_ibfk_2` FOREIGN KEY (`a`) REFERENCES `fkp` (`id`),\n  CONSTRAINT `fk2_ibfk_3` FOREIGN KEY (`c`) REFERENCES `fkp` (`id`),\n  CONSTRAINT `fk2_ibfk_4` FOREIGN KEY (`d`) REFERENCES `fkp` (`u`)\n)",
		"fk3": "  `x` int DEFAULT NULL,\n  `d` int DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `d` (`d`),\n  CONSTRAINT `fk3_ibfk_1` FOREIGN KEY (`d`) REFERENCES `fkp` (`u`)\n)",
		"fk4": "  PRIMARY KEY (`id`),\n  KEY `fx` (`d`),\n  CONSTRAINT `fk4_ibfk_1` FOREIGN KEY (`d`) REFERENCES `fkp` (`u`),\n  CONSTRAINT `fx` FOREIGN KEY (`d`) REFERENCES `fkp` (`id`)\n)",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table); !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE %s lacks\n%s\ngot:\n%s", table, want, got)
		}
	}
}
