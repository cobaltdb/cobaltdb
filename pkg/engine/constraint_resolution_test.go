package engine

import (
	"strings"
	"testing"
)

func TestDropConstraintUsesTableLocalName(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE first_t (a INT, UNIQUE KEY ux (a), UNIQUE KEY fresh (a))",
		"CREATE TABLE second_t (a INT, UNIQUE KEY ux (a))",
		"CREATE TABLE third_t (a INT, UNIQUE KEY ux (a))",
		"INSERT INTO first_t VALUES (1)",
		"ALTER TABLE second_t DROP CONSTRAINT UX",
		"ALTER TABLE third_t RENAME INDEX ux TO fresh",
		"ALTER TABLE third_t DROP CONSTRAINT Fresh",
		"INSERT INTO second_t VALUES (1),(1)",
		"INSERT INTO third_t VALUES (1),(1)")
	if _, err := db.Exec(ctx, "INSERT INTO first_t VALUES (1)"); err == nil {
		t.Fatal("another table lost its unique key")
	}
	if len(db.catalog.GetTableIndexes("first_t")) != 2 {
		t.Fatal("both original keys must remain on first_t")
	}
}

func TestDropCheckWithSameNamedForeignKey(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"INSERT INTO p VALUES (-1)",
		"CREATE TABLE c (a INT, CONSTRAINT same FOREIGN KEY (a) REFERENCES p(id), CONSTRAINT same CHECK (a > 0))",
		"ALTER TABLE c DROP CHECK SAME",
		"INSERT INTO c VALUES (-1)")
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (3)"); err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
		t.Fatalf("expected foreign key failure, got %v", err)
	}
}

func TestDropConstraintNeedsForeignKeyReplacement(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (a INT, UNIQUE KEY ux (a))",
		"CREATE TABLE c (a INT, UNIQUE KEY ux (a), CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(a))")
	for _, sql := range []string{
		"ALTER TABLE p DROP CONSTRAINT ux",
		"ALTER TABLE c DROP CONSTRAINT ux",
		"ALTER TABLE p DROP CONSTRAINT ux, ADD KEY alt (a)",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "needed in a foreign key constraint") {
			t.Fatalf("%s: expected dependency error, got %v", sql, err)
		}
	}
	execAll(t, db, ctx, "ALTER TABLE p DROP CONSTRAINT ux, ADD UNIQUE KEY alt (a)",
		"ALTER TABLE c DROP CONSTRAINT ux, ADD KEY alt (a)")
}

func TestImplicitIndexNameNeedsFullKey(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE p (a VARCHAR(20) PRIMARY KEY)",
		"CREATE TABLE c (a VARCHAR(20), b INT, FOREIGN KEY (a) REFERENCES p(a))")
	for _, sql := range []string{"CREATE INDEX a ON c (b)", "ALTER TABLE c ADD KEY a (b,a)", "ALTER TABLE c ADD UNIQUE KEY a (a(3))"} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "Duplicate key name") {
			t.Fatalf("%s: expected name conflict, got %v", sql, err)
		}
	}
	execAll(t, db, ctx, "ALTER TABLE c ADD KEY (a(3))")
	if !db.catalog.IsImplicitIndexOf("a", "c") || !db.tableHasIndexNamed("c", "a_2") {
		t.Fatalf("expected full generated index and separately named prefix, got %+v", db.catalog.GetTableIndexes("c"))
	}
	execAll(t, db, ctx, "ALTER TABLE c ADD KEY a (a(20), b)")
	if db.catalog.IsImplicitIndexOf("a", "c") || len(db.catalog.ForeignKeysWithoutIndex("c")) != 0 {
		t.Fatal("a full-width key should replace the generated index")
	}
}

func TestAlterConstraintNameReuse(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (a INT PRIMARY KEY)",
		"CREATE TABLE c (a INT, b INT, UNIQUE KEY ux (b), KEY src (a), CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(a))",
		"ALTER TABLE c DROP CONSTRAINT UX, RENAME INDEX src TO ux",
		"CREATE TABLE d (a INT, b INT, UNIQUE KEY ux (b), CONSTRAINT fk_d FOREIGN KEY (a) REFERENCES p(a))",
		"ALTER TABLE d DROP CONSTRAINT ux, ADD INDEX ux (b)",
		"ALTER TABLE d ADD KEY fk_d (a,b), ADD COLUMN x INT")
	if db.catalog.IsImplicitIndexOf("fk_d", "d") || len(db.catalog.ForeignKeysWithoutIndex("d")) != 0 {
		t.Fatal("expected a full replacement index for fk_d")
	}
}

func TestAlterConstraintReuseRollback(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE c (a INT, b INT, UNIQUE KEY ux (a))",
		"INSERT INTO c VALUES (1,5),(2,5)")
	_, err := db.Exec(ctx, "ALTER TABLE c DROP CONSTRAINT ux, ADD UNIQUE KEY ux (b)")
	if err == nil || !strings.Contains(err.Error(), "duplicate value") {
		t.Fatalf("expected duplicate data in the replacement index, got %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (1,9)"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("original index lost after failed ALTER, got %v", err)
	}
	execAll(t, db, ctx, "INSERT INTO c VALUES (3,5)")
}
