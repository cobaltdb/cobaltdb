package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// TestSelectIntoOutfile pins MySQL 8.4's files for SELECT ... INTO OUTFILE
// and DUMPFILE (byte for byte, from a MySQL run): fields and lines
// terminated, special characters escaped, NULL as \N, DECIMAL values at
// their scale, OPTIONALLY ENCLOSED strings quoted; an existing file is
// 1086, more than one row for DUMPFILE 1172, and a file outside the
// allowed directories 1290. It was a parse error.
func TestSelectIntoOutfile(t *testing.T) {
	dir := t.TempDir()
	opts := engine.DefaultOptions()
	opts.Security.FDWAllowedDirs = []string{dir}
	edb, err := engine.Open(filepath.Join(dir, "of.db"), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	exec := func(q string) error {
		_, err := db.ExecContext(ctx, q)
		return err
	}
	for _, q := range []string{
		"CREATE TABLE ofx (id INT, s VARCHAR(20), d DECIMAL(5,2), f DOUBLE)",
		`INSERT INTO ofx VALUES (1, 'a\tb', 1.50, 0.5), (2, NULL, NULL, 1e20), (3, 'q"u,o\\te\nx', -2.00, 3)`,
	} {
		if err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	o1, o2, o3 := filepath.Join(dir, "o1.txt"), filepath.Join(dir, "o2.csv"), filepath.Join(dir, "o3.bin")
	res, err := db.ExecContext(ctx, "SELECT * FROM ofx ORDER BY id INTO OUTFILE '"+o1+"'")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 3 {
		t.Errorf("INTO OUTFILE rows affected = %d, want 3", n)
	}
	if err := exec("SELECT * FROM ofx ORDER BY id INTO OUTFILE '" + o2 + `' FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\r\n'`); err != nil {
		t.Fatal(err)
	}
	if err := exec("SELECT s FROM ofx WHERE id = 1 INTO DUMPFILE '" + o3 + "'"); err != nil {
		t.Fatal(err)
	}
	for file, want := range map[string]string{
		o1: "1\ta\\\tb\t1.50\t0.5\n2\t\\N\t\\N\t1e20\n3\tq\"u,o\\\\te\\\nx\t-2.00\t3\n",
		o2: "1,\"a\tb\",1.50,0.5\r\n2,\\N,\\N,1e20\r\n3,\"q\\\"u,o\\\\te\nx\",-2.00,3\r\n",
		o3: "a\tb",
	} {
		got, err := os.ReadFile(file)
		if err != nil || string(got) != want {
			t.Errorf("%s:\n got  %q (%v)\n want %q", filepath.Base(file), got, err, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT * FROM ofx INTO OUTFILE '" + o1 + "'":                        "already exists",
		"SELECT * FROM ofx INTO DUMPFILE '" + filepath.Join(dir, "o4") + "'": "more than one row",
		"SELECT * FROM ofx INTO OUTFILE '/tmp/cobalt_outfile_test.txt'":      "secure-file-priv",
	} {
		if err := exec(q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	var priv string
	if err := db.QueryRowContext(ctx, "SELECT @@secure_file_priv").Scan(&priv); err != nil || priv != dir+string(filepath.Separator) {
		t.Errorf("@@secure_file_priv = %q, %v; want %q", priv, err, dir+"/")
	}
	if _, err := os.Stat("/tmp/cobalt_outfile_test.txt"); err == nil {
		t.Error("a file outside the allowed directories was written")
	}
}
