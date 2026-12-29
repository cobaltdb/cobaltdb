package engine

import (
	"strings"
	"testing"
)

// Partition definitions are checked as MySQL 8.4 checks them: counts,
// VALUES clauses, names, RANGE bounds, LIST values, the columns read and,
// in MySQL sessions, their types and the unique keys holding them.
func TestPartitionDefinitionErrors(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	cases := map[string]string{
		"CREATE TABLE p1 (a INT) PARTITION BY HASH(a) PARTITIONS 0":                                                                   "Number of partitions = 0 is not an allowed value",
		"CREATE TABLE p1 (a TINYINT) PARTITION BY KEY(a) PARTITIONS 9000":                                                             "Too many partitions (including subpartitions) were defined",
		"CREATE TABLE p1 (a INT) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (10), PARTITION P0 VALUES LESS THAN (20))":     "Duplicate partition name P0",
		"CREATE TABLE p1 (a INT) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (20), PARTITION p1 VALUES LESS THAN (20))":     "VALUES LESS THAN value must be strictly increasing for each partition",
		"CREATE TABLE p1 (a INT) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN MAXVALUE, PARTITION p1 VALUES LESS THAN (10))": "MAXVALUE can only be used in last partition definition",
		"CREATE TABLE p1 (a INT) PARTITION BY LIST (a) (PARTITION p0 VALUES IN (1, 2), PARTITION p1 VALUES IN (2))":                   "Multiple definition of same constant in list partitioning",
		"CREATE TABLE p1 (a INT) PARTITION BY HASH (a) (PARTITION p0 VALUES IN (1))":                                                  "Only LIST PARTITIONING can use VALUES IN in partition definition",
		"CREATE TABLE p1 (a INT) PARTITION BY LIST (a) (PARTITION p0 VALUES LESS THAN (1))":                                           "Only RANGE PARTITIONING can use VALUES LESS THAN in partition definition",
		"CREATE TABLE p1 (a INT) PARTITION BY RANGE (a) (PARTITION p0)":                                                               "Syntax error: RANGE PARTITIONING requires definition of VALUES LESS THAN for each partition",
		"CREATE TABLE p1 (a INT) PARTITION BY KEY(nope)":                                                                              "Field in list of fields for partition function not found in table",
		"CREATE TABLE p1 (a INT, b INT) PARTITION BY KEY() PARTITIONS 2":                                                              "Field in list of fields for partition function not found in table",
		"CREATE TABLE p1 (a INT, b INT) PARTITION BY HASH(a + nope)":                                                                  "Unknown column 'nope' in 'partition function'",
		"CREATE TABLE p1 (a DECIMAL(5,0)) PARTITION BY HASH(a)":                                                                       "Field 'a' is of a not allowed type for this type of partitioning",
		"CREATE TABLE p1 (a INT, b INT, UNIQUE (a), PRIMARY KEY (b)) PARTITION BY HASH(a)":                                            "A PRIMARY KEY must include all columns",
		"CREATE TABLE p1 (a INT UNIQUE, b INT) PARTITION BY HASH(b)":                                                                  "A UNIQUE INDEX must include all columns",
	}
	for sql, want := range cases {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	execAll(t, db, ctx,
		"CREATE TABLE r (a INT, b INT, PRIMARY KEY (a)) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (10))",
		"CREATE TABLE l (a INT) PARTITION BY LIST (a) (PARTITION p0 VALUES IN (1, NULL))",
		"CREATE TABLE k (a INT, b INT NOT NULL UNIQUE) PARTITION BY KEY() PARTITIONS 2",
		"CREATE TABLE y (a BIGINT UNSIGNED, v YEAR) PARTITION BY HASH(v)",
		"CREATE TABLE plain (a INT, b INT, PRIMARY KEY (a))",
	)
	for sql, want := range map[string]string{
		"ALTER TABLE r ADD PARTITION (PARTITION p1 VALUES LESS THAN (5))":  "strictly increasing",
		"ALTER TABLE r ADD PARTITION (PARTITION P0 VALUES LESS THAN (50))": "Duplicate partition name P0",
		"ALTER TABLE l ADD PARTITION (PARTITION p1 VALUES IN (NULL))":      "Multiple definition of same constant",
		"CREATE UNIQUE INDEX ub ON r (b)":                                  "A UNIQUE INDEX must include all columns",
		"ALTER TABLE plain PARTITION BY HASH(b)":                           "A PRIMARY KEY must include all columns",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	execAll(t, db, ctx, "ALTER TABLE r ADD UNIQUE (b, a)", "ALTER TABLE r ADD PARTITION (PARTITION p1 VALUES LESS THAN (50))")
}
