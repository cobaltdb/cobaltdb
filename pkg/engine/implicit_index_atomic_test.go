package engine

import (
	"context"
	"reflect"
	"testing"
)

func TestFailedImplicitIndexReplacement(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (a INT, b INT, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id), KEY tail (b))",
		"INSERT INTO p VALUES (1)", "INSERT INTO c VALUES (1,1),(1,2)")
	before := db.catalog.GetTableIndexes("c")
	for _, sql := range []string{"CREATE UNIQUE INDEX fk ON c(a)", "CREATE INDEX fk ON c(a,missing)"} {
		if _, err := db.Exec(ctx, sql); err == nil {
			t.Fatalf("expected %s to fail", sql)
		}
		if got := db.catalog.GetTableIndexes("c"); !reflect.DeepEqual(got, before) {
			t.Fatalf("%s changed the indexes: %+v -> %+v", sql, before, got)
		}
	}
	// The embedded API supports transactional DDL. MySQL sessions
	// implicitly commit before CREATE INDEX.
	execAll(t, db, context.Background(), "BEGIN", "CREATE INDEX fk ON c(a,b)", "ROLLBACK")
	if got := db.catalog.GetTableIndexes("c"); !reflect.DeepEqual(got, before) {
		t.Fatalf("rollback changed the original indexes: %+v", got)
	}
	execAll(t, db, ctx, "ALTER TABLE c DROP FOREIGN KEY fk")
	if _, err := db.Exec(ctx, "CREATE UNIQUE INDEX fk ON c(a)"); err == nil {
		t.Fatal("expected duplicate values")
	}
	if got := db.catalog.GetTableIndexes("c"); !reflect.DeepEqual(got, before) {
		t.Fatalf("failed build lost a retained index: %+v", got)
	}
}
