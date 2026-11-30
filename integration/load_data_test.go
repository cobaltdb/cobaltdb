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

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// LOAD DATA [LOCAL] INFILE failed to parse. Over the MySQL protocol the
// server now asks the client for a LOCAL file and loads it with MySQL's
// field rules; expected values are MySQL 8.4's.
func TestLoadDataLocalInfile(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "load.csv")
	content := "id,name,score\n1,alpha,1.5\n2,\"be,ta\",\\N\n3,\"say \"\"hi\"\"\",3\n4,tab\\there,4\n"
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	mysql.RegisterLocalFile(file)
	defer mysql.DeregisterLocalFile(file)

	edb, err := engine.Open(filepath.Join(dir, "ld.db"), nil)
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
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	exec := func(q string) int64 {
		t.Helper()
		res, err := c.ExecContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		n, _ := res.RowsAffected()
		return n
	}
	rows := func(q string) string {
		t.Helper()
		r, err := c.QueryContext(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		cols, _ := r.Columns()
		var out []string
		for r.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			cells := make([]string, len(vals))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";")
	}
	exec("CREATE TABLE ld (id INT PRIMARY KEY, name VARCHAR(20), score DECIMAL(4,1))")
	opts := " FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' IGNORE 1 LINES"
	if n := exec("LOAD DATA LOCAL INFILE '" + file + "' INTO TABLE ld" + opts); n != 4 {
		t.Errorf("loaded %d rows, want 4", n)
	}
	if got := rows("SELECT id, name, score FROM ld ORDER BY id"); got != "1|alpha|1.5;2|be,ta|NULL;3|say \"hi\"|3.0;4|tab\there|4.0" {
		t.Errorf("rows = %q", got)
	}
	// LOCAL skips duplicate keys, as MySQL does.
	exec("LOAD DATA LOCAL INFILE '" + file + "' INTO TABLE ld" + opts)
	exec("LOAD DATA LOCAL INFILE '" + file + "' REPLACE INTO TABLE ld" + opts + " (id, @n, @s) SET name = UPPER(@n), score = @s * 2")
	if got := rows("SELECT id, name, score FROM ld ORDER BY id"); got != "1|ALPHA|3.0;2|BE,TA|NULL;3|SAY \"HI\"|6.0;4|TAB\tHERE|8.0" {
		t.Errorf("after REPLACE with SET: %q", got)
	}
	exec("CREATE TABLE ld2 (a VARCHAR(10), b VARCHAR(30) DEFAULT 'dflt', c INT)")
	exec("LOAD DATA LOCAL INFILE '" + file + "' INTO TABLE ld2" + opts + " (a, b)")
	if got := rows("SELECT a, b, c FROM ld2 WHERE a = '1'"); got != "1|alpha|NULL" {
		t.Errorf("column list: %q", got)
	}
	// A server file outside the allowed directories (none configured).
	if _, err := c.ExecContext(ctx, "LOAD DATA INFILE '"+file+"' INTO TABLE ld2"); err == nil || !strings.Contains(err.Error(), "1290") {
		t.Errorf("server file without allowed directories: %v", err)
	}
}

// Server-side LOAD DATA INFILE reads only inside Security.FDWAllowedDirs,
// loads many batches, and a failing row loads nothing (one statement).
func TestLoadDataServerFile(t *testing.T) {
	dir := t.TempDir()
	opts := engine.DefaultOptions()
	opts.Security.FDWAllowedDirs = []string{dir}
	db, err := engine.Open(filepath.Join(dir, "srv.db"), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	var b strings.Builder
	for i := 1; i <= 2500; i++ {
		fmt.Fprintf(&b, "%d\tname %d\n", i, i)
	}
	good := filepath.Join(dir, "good.tsv")
	if err := os.WriteFile(good, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(dir, "bad.tsv")
	if err := os.WriteFile(bad, []byte(b.String()+"x\tnot a number\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE big (id INT PRIMARY KEY, name VARCHAR(20))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE big2 (id INT PRIMARY KEY, name VARCHAR(20))"); err != nil {
		t.Fatal(err)
	}
	res, err := db.Exec(ctx, "LOAD DATA INFILE '"+good+"' INTO TABLE big")
	if err != nil || res.RowsAffected != 2500 {
		t.Fatalf("LOAD DATA: %d rows, %v", res.RowsAffected, err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*), MAX(name) FROM big WHERE id > 2400"); got != "100|name 2500" {
		t.Errorf("big = %s", got)
	}
	if _, err := db.Exec(ctx, "LOAD DATA INFILE '"+bad+"' INTO TABLE big2"); err == nil {
		t.Fatal("a file with a bad row loaded")
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM big2"); got != "0" {
		t.Errorf("a failed LOAD DATA left %s rows", got)
	}
	if _, err := db.Exec(ctx, "LOAD DATA INFILE '/etc/hostname' INTO TABLE big2"); err == nil {
		t.Error("a file outside the allowed directories was read")
	}
}

// LOAD DATA LOCAL streams the client's packets to the engine (a pipe in
// handleLoadDataLocal) instead of holding the file, which was capped at
// 1 GiB: a file of many packets loads whole, and one failing midway loads
// nothing while the rest of the transfer is drained, so the connection
// stays usable.
func TestLoadDataLocalStreams(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.tsv")
	bad := filepath.Join(dir, "bad.tsv")
	var sb strings.Builder
	for i := 0; i < 200000; i++ {
		fmt.Fprintf(&sb, "%d\tname %d with some padding text\n", i, i)
	}
	if err := os.WriteFile(good, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	sb.Reset()
	for i := 0; i < 50000; i++ {
		fmt.Fprintf(&sb, "%d\tn%d\n", i, i)
	}
	if err := os.WriteFile(bad, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	mysql.RegisterLocalFile(good)
	mysql.RegisterLocalFile(bad)
	defer mysql.DeregisterLocalFile(good)
	defer mysql.DeregisterLocalFile(bad)

	edb, err := engine.Open(filepath.Join(dir, "ls.db"), nil)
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
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, "CREATE TABLE ls (id INT PRIMARY KEY, name VARCHAR(40))"); err != nil {
		t.Fatal(err)
	}
	res, err := c.ExecContext(ctx, "LOAD DATA LOCAL INFILE '"+good+"' INTO TABLE ls")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 200000 {
		t.Fatalf("loaded %d rows, want 200000", n)
	}
	// LOCAL ignores data errors, as MySQL does; a trigger's SIGNAL still
	// stops the statement at row 30,000.
	for _, q := range []string{
		"CREATE TABLE lb (id INT PRIMARY KEY, name VARCHAR(40))",
		"CREATE TRIGGER lb_stop BEFORE INSERT ON lb FOR EACH ROW BEGIN IF NEW.id = 30000 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stop'; END IF; END",
	} {
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.ExecContext(ctx, "LOAD DATA LOCAL INFILE '"+bad+"' INTO TABLE lb"); err == nil || !strings.Contains(err.Error(), "stop") {
		t.Fatalf("the load stopped by a trigger: %v", err)
	}
	var n, last int
	if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM lb").Scan(&n); err != nil || n != 0 {
		t.Fatalf("after the failed load: %d rows, %v (want 0: one statement)", n, err)
	}
	if err := c.QueryRowContext(ctx, "SELECT COUNT(*), MAX(id) FROM ls").Scan(&n, &last); err != nil || n != 200000 || last != 199999 {
		t.Fatalf("the connection after the failed load: %d rows, max %d, %v", n, last, err)
	}
}
