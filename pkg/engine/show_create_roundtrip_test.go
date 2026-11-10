package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// Loading application schemas (mysqldump --no-data) into CobaltDB and
// comparing SHOW CREATE TABLE with MySQL's found: a backslash in a stored
// DEFAULT was not escaped, so after a restart Nextcloud's DEFAULT
// 'OCA\WorkflowEngine\Entity\File' read 'OCAWorkflowEngineEntityFile';
// double(M,D) defaults lost their scale ('0.0000'); a nullable TIMESTAMP
// with a default lost its NULL; foreign key column lists are written with
// ", " by MySQL; ROW_FORMAT was dropped.
func TestShowCreateRoundTripsMySQLSchemas(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rt.db")
	ctx := context.Background()
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		"CREATE TABLE p (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b))",
		"CREATE TABLE bs (id INT, v varchar(100) NOT NULL DEFAULT 'OCA\\\\Work\\\\File', w varchar(20) DEFAULT 'it''s', " +
			"amount double(15,4) NOT NULL DEFAULT '0.0000', seen timestamp NULL DEFAULT CURRENT_TIMESTAMP, pa INT, pb INT, " +
			"CONSTRAINT fk_p FOREIGN KEY (pa, pb) REFERENCES p (a, b)) ENGINE=InnoDB ROW_FORMAT=DYNAMIC",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "INSERT INTO bs (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	var v, w string
	rows, err := db.Query(ctx, "SELECT v, w FROM bs")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() || rows.Scan(&v, &w) != nil {
		t.Fatal("no row")
	}
	rows.Close()
	if v != `OCA\Work\File` || w != "it's" {
		t.Fatalf("defaults after reopen: %q %q", v, w)
	}
	rows, err = db.Query(ctx, "SHOW CREATE TABLE bs")
	if err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if !rows.Next() || rows.Scan(&name, &ddl) != nil {
		t.Fatal("SHOW CREATE TABLE returned nothing")
	}
	rows.Close()
	for _, want := range []string{
		"`v` varchar(100) NOT NULL DEFAULT 'OCA\\\\Work\\\\File',",
		"`amount` double(15,4) NOT NULL DEFAULT '0.0000',",
		"`seen` timestamp NULL DEFAULT CURRENT_TIMESTAMP,",
		"FOREIGN KEY (`pa`, `pb`) REFERENCES `p` (`a`, `b`)",
		"ROW_FORMAT=DYNAMIC",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, ddl)
		}
	}
	rows, err = db.Query(ctx, "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'bs' AND COLUMN_NAME IN ('v', 'amount') ORDER BY ORDINAL_POSITION")
	if err != nil {
		t.Fatal(err)
	}
	var defs []string
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			t.Fatal(err)
		}
		defs = append(defs, d)
	}
	rows.Close()
	if strings.Join(defs, "|") != `OCA\Work\File|0.0000` {
		t.Errorf("COLUMN_DEFAULT = %q", defs)
	}
}
