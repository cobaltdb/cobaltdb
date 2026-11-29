package integration

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// A large SELECT result is sent while it is read (engine row_stream.go,
// textRowStreamer): over the wire it must carry the column types and
// values of the same rows sent whole, and an error after rows were sent
// must reach the client.
func TestStreamedResultOverTheWire(t *testing.T) {
	edb, err := engine.Open(filepath.Join(t.TempDir(), "w.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE st (id INT PRIMARY KEY, d DECIMAL(6,2), dt DATETIME, s VARCHAR(10), j JSON, y YEAR, n INT ZEROFILL)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 9000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO st VALUES ")
		for k := i; k < i+1000; k++ {
			if k > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d.%d, '2024-01-%02d 10:00:%02d', 's%d', '{\"a\": %d}', %d, %d)", k, k%100, k%10, k%28+1, k%60, k, k, 1990+k%30, k%50)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	read := func(q string) (types string, rows []string) {
		t.Helper()
		r, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		cts, _ := r.ColumnTypes()
		for _, ct := range cts {
			types += ct.DatabaseTypeName() + " "
		}
		vals := make([]sql.RawBytes, len(cts))
		dest := make([]interface{}, len(cts))
		for i := range vals {
			dest[i] = &vals[i]
		}
		for r.Next() {
			if err := r.Scan(dest...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, string(v))
			}
			rows = append(rows, strings.Join(parts, "|"))
		}
		if err := r.Err(); err != nil {
			t.Fatal(err)
		}
		return types, rows
	}
	types, all := read("SELECT * FROM st") // streamed
	var whole []string
	for off := 0; off < 9000; off += 3000 { // pages under the streaming threshold
		pt, page := read(fmt.Sprintf("SELECT * FROM st LIMIT 3000 OFFSET %d", off))
		if pt != types {
			t.Fatalf("column types: streamed %q, whole %q", types, pt)
		}
		whole = append(whole, page...)
	}
	if len(all) != 9000 || strings.Join(all, "\n") != strings.Join(whole, "\n") {
		t.Fatalf("streamed rows (%d) differ from the rows sent whole (%d)", len(all), len(whole))
	}

	// An error after the first rows were sent ends the result with it.
	r, err := db.Query("SELECT id, CAST(IF(id = 7000, 'x{', '1') AS JSON) FROM st")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for r.Next() {
		n++
	}
	if err := r.Err(); err == nil || !strings.Contains(err.Error(), "JSON") {
		t.Fatalf("after %d rows: error %v, want the JSON error", n, err)
	}
	r.Close()
	if n <= 4096 { // a result sent whole carries the error alone
		t.Fatalf("%d rows arrived before the error: the result was not streamed", n)
	}
	var c int
	if err := db.QueryRow("SELECT COUNT(*) FROM st").Scan(&c); err != nil || c != 9000 {
		t.Fatalf("the connection after the error: %d, %v", c, err)
	}
}
