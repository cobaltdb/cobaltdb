package engine

import (
	"strings"
	"testing"
)

// ALTER TABLE statements MySQL runs as ALGORITHM=COPY (named, or forced by
// ADD FOREIGN KEY with checks on, an enforced ADD CHECK or a type change)
// refuse renaming a foreign key's column (1846) and, with checks on,
// changing its data (1832, 1833 for another table's key on it).
func TestCopyAlterForeignKeyColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE, v VARCHAR(10) UNIQUE)",
		"CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, s VARCHAR(10), " +
			"CONSTRAINT fb FOREIGN KEY (b) REFERENCES p (id), CONSTRAINT fs FOREIGN KEY (s) REFERENCES p (v), " +
			"CONSTRAINT fa FOREIGN KEY (a) REFERENCES p (u), CONSTRAINT ck CHECK (id > 0))",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	refused := map[string]string{
		"ALTER TABLE c MODIFY b INT NOT NULL, ALGORITHM=COPY":                         "Cannot change column 'b': used in a foreign key constraint 'fb'",
		"ALTER TABLE c MODIFY b INT NOT NULL, ADD FOREIGN KEY (id) REFERENCES p (id)": "Cannot change column 'b': used in a foreign key constraint 'fb'",
		"ALTER TABLE c ADD CHECK (id < 100), MODIFY s VARCHAR(5)":                     "Cannot change column 's': used in a foreign key constraint 'fs'",
		"ALTER TABLE c MODIFY s VARCHAR(70), ALGORITHM COPY":                          "Cannot change column 's': used in a foreign key constraint 'fs'",
		"ALTER TABLE p MODIFY u INT NOT NULL, ALGORITHM=COPY":                         "used in a foreign key constraint 'fa' of table '",
		"ALTER TABLE c RENAME COLUMN b TO x, ALGORITHM=COPY":                          "Columns participating in a foreign key are renamed",
		"ALTER TABLE p CHANGE u uu INT, MODIFY id BIGINT":                             "Columns participating in a foreign key are renamed",
		"ALTER TABLE c ADD FOREIGN KEY (id) REFERENCES p (id), ALGORITHM=INPLACE":     "Adding foreign keys needs foreign_key_checks=OFF",
	}
	for q, want := range refused {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	for _, q := range []string{
		"ALTER TABLE c MODIFY b INT NOT NULL",                // in place
		"ALTER TABLE c MODIFY s VARCHAR(60), ALGORITHM=COPY", // grows within one length byte
		"ALTER TABLE c ADD CONSTRAINT ck2 CHECK (id < 9) NOT ENFORCED, RENAME COLUMN a TO aa",
		"ALTER TABLE c DROP CHECK ck, DROP CHECK ck", // dropped once
		"SET FOREIGN_KEY_CHECKS = 0",
		"ALTER TABLE c MODIFY s VARCHAR(60) NOT NULL, ALGORITHM=COPY",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}
