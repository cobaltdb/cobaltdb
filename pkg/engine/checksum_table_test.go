package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// TestChecksumTableMatchesMySQL: CHECKSUM TABLE is MySQL's row CRC sum
// over InnoDB's record format, so a table gives MySQL 8.4's checksum
// (values below are MySQL's), also after a reopen.
func TestChecksumTableMatchesMySQL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ck.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx,
		"CREATE TABLE ck7 (id INT PRIMARY KEY, a SMALLINT, d DECIMAL(10,3), dt DATETIME(3), tm TIME(1), c CHAR(3), e ENUM('x','y'), s SET('p','q'), j JSON, b BIT(9), y YEAR, f FLOAT DEFAULT 2.5)",
		`INSERT INTO ck7 VALUES (1, -7, -12.5, '2024-02-29 23:59:59.125', '-12:00:01.5', 'ab', 'y', 'p,q', '{"k": [1, "v"]}', 300, 2024, 1.25), (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
		"CREATE TABLE ck8 (a INT, b INT NOT NULL)",
		"INSERT INTO ck8 VALUES (1, 2), (NULL, 3)",
		"CREATE TABLE ck9 (id INT PRIMARY KEY, v VARCHAR(5))")
	const want = "cobaltdb.ck7,1822386281 cobaltdb.ck8,2768744321 cobaltdb.ck9,0 cobaltdb.nonex,<nil>"
	if got := queryRowsText(t, db, ctx, "CHECKSUM TABLE ck7, ck8, ck9, nonex"); got != want {
		t.Fatalf("CHECKSUM TABLE:\n got %s\nwant %s", got, want)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := queryRowsText(t, db, ctx, "CHECKSUM TABLE ck7, ck8, ck9, nonex EXTENDED"); got != want {
		t.Fatalf("CHECKSUM TABLE after reopen:\n got %s\nwant %s", got, want)
	}
	if got := queryRowsText(t, db, ctx, "CHECKSUM TABLE ck8 QUICK"); got != "cobaltdb.ck8,<nil>" {
		t.Fatalf("CHECKSUM TABLE QUICK: %s", got)
	}
}
