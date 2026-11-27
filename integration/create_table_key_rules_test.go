package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CREATE TABLE keys as MySQL checks and names them: an unnamed key is
// named against the keys before it only, so a later key of that name is
// 1061 (`a INT UNIQUE, KEY a (b)`); a key prefix needs a string column no
// shorter than it (1089) and one as long as the column is the whole
// column; FOREIGN KEY index_name (...) names the generated index when the
// constraint has no name. Expected texts and errors copied from MySQL 8.4.
func TestCreateTableKeyRules(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, c := range []struct{ q, err string }{
		{"CREATE TABLE x1 (a INT, KEY (a), KEY a (a))", "Duplicate key name 'a'"},
		{"CREATE TABLE x2 (a INT UNIQUE, KEY a (a))", "Duplicate key name 'a'"},
		{"CREATE TABLE x3 (a INT, b INT, KEY (b), KEY b (a))", "Duplicate key name 'b'"},
		{"CREATE TABLE x5 (a INT, b INT, KEY b (a), KEY (b))", ""},
		{"CREATE TABLE x7 (a INT, c VARCHAR(10), KEY (c(20)))", "Incorrect prefix key"},
		{"CREATE TABLE x8 (a INT, c INT, KEY (c(2)))", "Incorrect prefix key"},
		{"CREATE TABLE x9 (a INT, c VARCHAR(10), d DATETIME, KEY (d(3)))", "Incorrect prefix key"},
		{"CREATE TABLE x10 (a INT, c VARBINARY(10), KEY (c(4)), UNIQUE (c(10)))", ""},
		{"CREATE TABLE x11 (a INT, c CHAR(5), t TEXT, KEY (c(5)), KEY (t(8)))", ""},
		{"CREATE TABLE x12 (a INT, c INT)", ""},
		{"CREATE INDEX ic ON x12 (c(3))", "Incorrect prefix key"},
		{"ALTER TABLE x12 ADD KEY (c(3))", "Incorrect prefix key"},
		{"CREATE TABLE cpar (id INT PRIMARY KEY, u INT UNIQUE)", ""},
		{"CREATE TABLE fx1 (id INT PRIMARY KEY, b INT, d INT, CONSTRAINT f43_1 FOREIGN KEY ix1 (d) REFERENCES cpar (u), FOREIGN KEY ix0 (b) REFERENCES cpar (id))", ""},
		{"CREATE TABLE fx2 (id INT PRIMARY KEY, b INT, d INT)", ""},
		{"ALTER TABLE fx2 ADD FOREIGN KEY ixb (b) REFERENCES cpar (id), ADD CONSTRAINT cd FOREIGN KEY ixd (d) REFERENCES cpar (id)", ""},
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
		"x5":  "  KEY `b` (`a`),\n  KEY `b_2` (`b`)\n",
		"x10": "  UNIQUE KEY `c_2` (`c`),\n  KEY `c` (`c`(4))\n",
		"x11": "  KEY `c` (`c`),\n  KEY `t` (`t`(8))\n",
		"fx1": "  PRIMARY KEY (`id`),\n  KEY `f43_1` (`d`),\n  KEY `ix0` (`b`),\n  CONSTRAINT `f43_1` FOREIGN KEY (`d`) REFERENCES `cpar` (`u`),\n  CONSTRAINT `fx1_ibfk_1` FOREIGN KEY (`b`) REFERENCES `cpar` (`id`)\n",
		"fx2": "  PRIMARY KEY (`id`),\n  KEY `ixb` (`b`),\n  KEY `cd` (`d`),\n  CONSTRAINT `cd` FOREIGN KEY (`d`) REFERENCES `cpar` (`id`),\n  CONSTRAINT `fx2_ibfk_1` FOREIGN KEY (`b`) REFERENCES `cpar` (`id`)\n",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE "+table); !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE %s lacks\n%s\ngot:\n%s", table, want, got)
		}
	}
}
