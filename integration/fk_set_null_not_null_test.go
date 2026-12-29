package integration

import (
	"context"
	"testing"
)

// TestForeignKeySetNullNeedsNullableColumns pins MySQL 8.4's 1830: a
// foreign key that sets its columns to NULL (ON DELETE or ON UPDATE SET
// NULL) refuses a NOT NULL column, in CREATE TABLE, ADD FOREIGN KEY and
// MODIFY/CHANGE; the failed MODIFY leaves the column as it was.
func TestForeignKeySetNullNeedsNullableColumns(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE fp (id INT PRIMARY KEY, u INT UNIQUE, UNIQUE (id, u))")
	mustExec(t, db, ctx, "CREATE TABLE f4 (id INT PRIMARY KEY, c INT NOT NULL)")
	mustExec(t, db, ctx, "CREATE TABLE f5 (id INT PRIMARY KEY, c INT, CONSTRAINT fz FOREIGN KEY (c) REFERENCES fp (id) ON DELETE SET NULL)")
	cases := []struct{ q, want string }{
		{"CREATE TABLE f2 (id INT PRIMARY KEY, c INT NOT NULL, FOREIGN KEY (c) REFERENCES fp (id) ON DELETE SET NULL)", "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'f2_ibfk_1' SET NULL"},
		{"CREATE TABLE f3 (id INT PRIMARY KEY, c INT NOT NULL, CONSTRAINT fx FOREIGN KEY (c) REFERENCES fp (id) ON UPDATE SET NULL)", "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'fx' SET NULL"},
		{"ALTER TABLE f4 ADD CONSTRAINT fy FOREIGN KEY (c) REFERENCES fp (id) ON DELETE SET NULL", "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'fy' SET NULL"},
		{"ALTER TABLE f4 ADD FOREIGN KEY (c) REFERENCES fp (id) ON DELETE SET NULL", "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'f4_ibfk_1' SET NULL"},
		{"ALTER TABLE f5 CHANGE c c INT NOT NULL", "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'fz' SET NULL"},
		{"ALTER TABLE f5 ADD COLUMN x INT, MODIFY c INT NOT NULL", "Column 'c' cannot be NOT NULL: needed in a foreign key constraint 'fz' SET NULL"},
		{"CREATE TABLE f6 (id INT PRIMARY KEY, c INT, d INT NOT NULL, CONSTRAINT fw FOREIGN KEY (c, d) REFERENCES fp (id, u) ON DELETE SET NULL)", "Column 'd' cannot be NOT NULL: needed in a foreign key constraint 'fw' SET NULL"},
	}
	for _, c := range cases {
		if _, err := db.Exec(ctx, c.q); err == nil || err.Error() != c.want {
			t.Errorf("%s: got %v, want %s", c.q, err, c.want)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'f5' AND COLUMN_NAME = 'c'"), "YES"; got != want {
		t.Errorf("f5.c IS_NULLABLE = %s, want %s", got, want)
	}
}
