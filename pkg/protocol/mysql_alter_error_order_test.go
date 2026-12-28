package protocol

import (
	"fmt"
	"testing"
)

// MySQL refuses a multi-action ALTER TABLE in the order of its phases: a
// dropped column a foreign key needs (1828), missing drop targets (1091),
// the new keys in statement order (1068 a second primary key, 1072 a
// missing column, 1170 a whole TEXT column), a dropped index a foreign
// key needs that no other action replaces (1553), the table's own and
// added foreign keys' column types over every new definition (3780), a
// copy renaming a foreign key's column (1846), then defaults (1067), rows
// (1366) and CHECK expressions (1054). Foreign keys are met in name
// order, those referencing a table child table by child table in creation
// order. Results are MySQL 8.4's.
func TestMySQLAlterErrorOrder(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE par (id INT PRIMARY KEY, u INT UNIQUE)")
	exec("CREATE TABLE ch (id INT PRIMARY KEY, b INT, c INT NOT NULL, d INT, KEY kb (b), KEY kd (d), " +
		"CONSTRAINT zfk FOREIGN KEY (b) REFERENCES par (id), CONSTRAINT afk FOREIGN KEY (b) REFERENCES par (u))")
	exec("CREATE TABLE ch2 (id INT PRIMARY KEY, p INT, CONSTRAINT a2 FOREIGN KEY (p) REFERENCES par (u))")
	check := func(q string, code int, msg string) {
		t.Helper()
		fails(q, code)
		if msg == "" {
			return
		}
		if got, want := rowsOf("SHOW WARNINGS"), fmt.Sprintf("Error|%d|%s", code, msg); got != want {
			t.Errorf("%s: SHOW WARNINGS %q, want %q", q, got, want)
		}
	}
	for _, c := range []struct {
		q    string
		code int
		msg  string
	}{
		{"ALTER TABLE ch ALTER COLUMN c SET DEFAULT NULL, DROP INDEX kb", 1553, ""},
		{"ALTER TABLE ch DROP INDEX kb, ADD COLUMN f INT AS (id * 2) FIRST, RENAME COLUMN b TO x", 1553, ""},
		{"ALTER TABLE ch DROP INDEX kb, ADD CONSTRAINT nf FOREIGN KEY (d) REFERENCES par (u)", 1553, ""},
		{"ALTER TABLE ch DROP COLUMN b, ADD KEY (b, c)", 1828, "Cannot drop column 'b': needed in a foreign key constraint 'afk'"},
		{"ALTER TABLE ch MODIFY c SMALLINT DEFAULT 2, DROP INDEX zz, DROP COLUMN b", 1828, ""},
		{"ALTER TABLE ch DROP COLUMN zz, DROP COLUMN b", 1828, ""},
		{"ALTER TABLE ch DROP FOREIGN KEY nosuch, DROP COLUMN b", 1828, ""},
		{"ALTER TABLE ch DROP FOREIGN KEY zfk, DROP COLUMN b", 1828, "Cannot drop column 'b': needed in a foreign key constraint 'afk'"},
		{"ALTER TABLE ch CHANGE b x INT, ADD CHECK (b <> 7)", 1846, ""},
		{"ALTER TABLE ch ADD KEY (zz), DROP COLUMN b", 1828, ""},
		{"ALTER TABLE ch DROP INDEX kb, ADD KEY (zz)", 1072, ""},
		{"ALTER TABLE ch DROP INDEX kb, DROP INDEX qq", 1091, ""},
		{"ALTER TABLE ch ADD CHECK (zz > 1), DROP INDEX kb", 1553, ""},
		{"ALTER TABLE ch ADD CHECK (zz > 1), MODIFY c INT DEFAULT 'abc'", 1067, ""},
		{"ALTER TABLE ch ADD CHECK (zz > 1), ADD FOREIGN KEY (d) REFERENCES nopar (id)", 1824, ""},
		{"ALTER TABLE ch MODIFY b BIGINT", 3780, "Referencing column 'b' and referenced column 'u' in foreign key constraint 'afk' are incompatible."},
		{"ALTER TABLE par DROP COLUMN u", 1829, "Cannot drop column 'u': needed in a foreign key constraint 'afk' of table 'ch'"},
		{"DROP TABLE par", 3730, "Cannot drop table 'par' referenced by a foreign key constraint 'afk' on table 'ch'."},
	} {
		check(c.q, c.code, c.msg)
	}
	exec("CREATE TABLE kt (id INT PRIMARY KEY, b INT, t TEXT, KEY kb (b), CONSTRAINT kfk FOREIGN KEY (b) REFERENCES par (id))")
	for _, c := range []struct {
		q    string
		code int
	}{
		{"ALTER TABLE kt ADD PRIMARY KEY (b), ADD KEY (zz)", 1068},
		{"ALTER TABLE kt ADD KEY (t), ADD KEY (zz)", 1170},
		{"ALTER TABLE kt ADD KEY (zz), ADD KEY (t)", 1072},
		{"ALTER TABLE kt ADD COLUMN e INT NULL PRIMARY KEY, ADD KEY (zz)", 1068},
		{"ALTER TABLE kt ADD COLUMN e INT NULL PRIMARY KEY", 1068},
		{"ALTER TABLE kt DROP INDEX kb, ADD PRIMARY KEY (b)", 1068},
		{"ALTER TABLE kt DROP INDEX kb, ADD KEY (t)", 1170},
		{"ALTER TABLE kt DROP PRIMARY KEY, ADD COLUMN e INT NULL PRIMARY KEY", 1171},
	} {
		fails(c.q, c.code)
	}
	exec("CREATE TABLE cv (id INT PRIMARY KEY, b INT, c VARCHAR(5), d INT, CONSTRAINT fb FOREIGN KEY (b) REFERENCES par (id))")
	exec("INSERT INTO par VALUES (1, 1)")
	exec("INSERT INTO cv VALUES (1, 1, 'v0', 1)")
	for _, q := range []string{
		"ALTER TABLE cv MODIFY c INT, MODIFY b VARCHAR(12)",
		"ALTER TABLE cv MODIFY d INT DEFAULT 'x', MODIFY b VARCHAR(12)",
		"ALTER TABLE cv ADD CHECK (zz > 0), MODIFY b VARCHAR(12)",
		"ALTER TABLE cv MODIFY c INT, ADD FOREIGN KEY (d) REFERENCES par (id), MODIFY b VARCHAR(12)",
	} {
		check(q, 3780, "Referencing column 'b' and referenced column 'id' in foreign key constraint 'fb' are incompatible.")
	}
	fails("ALTER TABLE cv MODIFY c INT, ADD CONSTRAINT nf FOREIGN KEY (c) REFERENCES par (u)", 1366)
	exec("ALTER TABLE cv ADD COLUMN e BIGINT")
	check("ALTER TABLE cv MODIFY c SMALLINT, ADD FOREIGN KEY (e) REFERENCES par (u)", 3780,
		"Referencing column 'e' and referenced column 'u' in foreign key constraint 'cv_ibfk_1' are incompatible.")
	check("ALTER TABLE cv ADD CONSTRAINT nf FOREIGN KEY (e) REFERENCES par (u), MODIFY d INT DEFAULT 'x'", 3780,
		"Referencing column 'e' and referenced column 'u' in foreign key constraint 'nf' are incompatible.")
}

// An ALTER TABLE that drops a column and adds one of the same name keeps
// the indexes over it whole, over the new column, as MySQL finds key parts
// by name in the new definition. Results are MySQL 8.4's.
func TestMySQLAlterReaddedColumnKeepsIndexes(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ad1 (id INT PRIMARY KEY, a INT, c VARCHAR(10), d INT, UNIQUE KEY a_2 (a, d), UNIQUE KEY d (d, a), KEY b (c))")
	exec("INSERT INTO ad1 VALUES (1, 5, 'v', 1)")
	exec("ALTER TABLE ad1 ADD COLUMN f INT UNIQUE KEY, ADD COLUMN a INT UNIQUE, DROP COLUMN a, ADD INDEX (c, a)")
	want := "ad1|CREATE TABLE `ad1` (\n  `id` int NOT NULL,\n  `c` varchar(10) DEFAULT NULL,\n  `d` int DEFAULT NULL,\n" +
		"  `f` int DEFAULT NULL,\n  `a` int DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `a_2` (`a`,`d`),\n" +
		"  UNIQUE KEY `d` (`d`,`a`),\n  UNIQUE KEY `f` (`f`),\n  UNIQUE KEY `a` (`a`),\n  KEY `b` (`c`),\n  KEY `c` (`c`,`a`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	if got := rowsOf("SHOW CREATE TABLE ad1"); got != want {
		t.Errorf("SHOW CREATE TABLE:\n%s\nwant\n%s", got, want)
	}
	if got, want := rowsOf("SELECT * FROM ad1"), "1|v|1||"; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
	if got, want := rowsOf("SELECT COUNT(*) FROM ad1 WHERE a IS NULL AND d = 1"), "1"; got != want {
		t.Errorf("index read %q, want %q", got, want)
	}
	// A key whose columns the statement drops goes with them, so an
	// added key may take its name.
	exec("CREATE TABLE al9 (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(10), d INT, UNIQUE KEY a (a), UNIQUE KEY c (c, b), KEY b (b), KEY b_2 (d, b), KEY ad (a, d))")
	exec("ALTER TABLE al9 ADD UNIQUE a (c), RENAME INDEX c TO d, DROP COLUMN a")
	exec("ALTER TABLE al9 ADD KEY b (c), DROP COLUMN b")
	want = "al9|CREATE TABLE `al9` (\n  `id` int NOT NULL,\n  `c` varchar(10) DEFAULT NULL,\n  `d` int DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`),\n  UNIQUE KEY `d` (`c`),\n  UNIQUE KEY `a` (`c`),\n  KEY `b_2` (`d`),\n  KEY `ad` (`d`),\n  KEY `b` (`c`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	if got := rowsOf("SHOW CREATE TABLE al9"); got != want {
		t.Errorf("SHOW CREATE TABLE:\n%s\nwant\n%s", got, want)
	}
}

// Generated column errors of a multi-action ALTER TABLE come where MySQL
// raises them: 1221 first, then 3821, then 3108/3106 as the columns are
// walked, before 1054, 1091, 1072, 1553 and 1828. Results are MySQL 8.4's.
func TestMySQLAlterGeneratedColumnErrorOrder(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	check := func(q string, code int, msg string) {
		t.Helper()
		fails(q, code)
		if got, want := rowsOf("SHOW WARNINGS"), fmt.Sprintf("Error|%d|%s", code, msg); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
	exec("CREATE TABLE gpar (id INT PRIMARY KEY)")
	exec("CREATE TABLE gk (id INT PRIMARY KEY, f INT, a INT, b INT, g INT AS (a + 1), s INT AS (b * 2) STORED, c INT, CONSTRAINT ck CHECK (c > 0), KEY kf (f), CONSTRAINT ff FOREIGN KEY (f) REFERENCES gpar (id))")
	dep := func(c string) string { return "Column '" + c + "' has a generated column dependency." }
	const stored = "'Changing the STORED status' is not supported for generated columns."
	check("ALTER TABLE gk DROP COLUMN f, DROP COLUMN a", 3108, dep("a"))
	check("ALTER TABLE gk DROP COLUMN b, DROP COLUMN a", 3108, dep("a"))
	check("ALTER TABLE gk DROP COLUMN a, ADD KEY (zz)", 3108, dep("a"))
	check("ALTER TABLE gk RENAME COLUMN a TO a2, DROP INDEX qq", 3108, dep("a"))
	check("ALTER TABLE gk DROP COLUMN b, ALTER COLUMN zz SET DEFAULT 1", 3108, dep("b"))
	check("ALTER TABLE gk MODIFY g INT AS (a + 2) STORED, DROP INDEX kf", 3106, stored)
	check("ALTER TABLE gk MODIFY g INT AS (a + 2) STORED, MODIFY zz INT", 3106, stored)
	check("ALTER TABLE gk DROP COLUMN f, ALTER COLUMN zz SET DEFAULT 1", 1054, "Unknown column 'zz' in 'gk'")
	check("ALTER TABLE gk DROP CHECK nock, DROP COLUMN a", 3821, "Check constraint 'nock' is not found in the table.")
	check("ALTER TABLE gk ALTER CHECK nock ENFORCED, MODIFY g INT AS (a + 2) STORED", 3821, "Check constraint 'nock' is not found in the table.")
	check("ALTER TABLE gk ADD COLUMN h INT AS (a + 1) DEFAULT 3, DROP CHECK nock", 1221, "Incorrect usage of DEFAULT and generated column")
	// A functional index's dependency comes after the generated columns'
	// (3837 after 3108), and a column goes with the functional index the
	// statement drops.
	exec("CREATE TABLE fx (id INT PRIMARY KEY, a INT, b INT, g INT AS (b + 1), KEY fi ((a * 2)))")
	check("ALTER TABLE fx RENAME COLUMN a TO a2, DROP COLUMN b", 3108, dep("b"))
	check("ALTER TABLE fx RENAME COLUMN a TO a2, DROP INDEX qq", 3837, "Column 'a' has a functional index dependency and cannot be dropped or renamed.")
	exec("ALTER TABLE fx DROP COLUMN a, DROP INDEX fi")
	// A column dropped with the generated columns that read it goes.
	exec("ALTER TABLE gk DROP COLUMN a, DROP COLUMN g")
	if got, want := rowsOf("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'gk' AND COLUMN_NAME IN ('a', 'g')"), "0"; got != want {
		t.Errorf("columns left %s, want %s", got, want)
	}
}
