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

// Prepared statements stream too (binaryRowStreamer): binary rows are
// written in their columns' fixed forms, so a large result streams only
// when its first rows' types are its columns' declared ones; a result
// typed by its values is sent whole, and a later value its declared type
// cannot carry ends the result with an error instead of a wrong value.
func TestStreamedBinaryResultOverTheWire(t *testing.T) {
	edb, err := engine.Open(filepath.Join(t.TempDir(), "b.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s&parseTime=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE sb (id INT PRIMARY KEY, t TINYINT, d DECIMAL(6,2), dt DATETIME(3), tm TIME, f DOUBLE, s VARCHAR(10), j JSON, y YEAR, v INT)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 9000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO sb VALUES ")
		for k := i; k < i+1000; k++ {
			if k > i {
				sb.WriteString(",")
			}
			v := fmt.Sprint(k)
			if k == 7000 {
				v = "5000000000" // past MySQL's INT: the engine's INT is 64-bit
			}
			fmt.Fprintf(&sb, "(%d, %d, %d.%d, '2024-01-%02d 10:00:%02d.%03d', '%d:%02d:00', %d.25, 's%d', '{\"a\": %d}', %d, %s)",
				k, k%100-50, k%100, k%10, k%28+1, k%60, k%1000, k%800, k%60, k, k, k, 1990+k%30, v)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	read := func(q string, args ...interface{}) (types string, rows []string, err error) {
		t.Helper()
		r, err := db.Query(q, args...) // arguments: a prepared statement
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		cts, _ := r.ColumnTypes()
		for _, ct := range cts {
			types += ct.DatabaseTypeName() + " "
		}
		vals := make([]interface{}, len(cts))
		dest := make([]interface{}, len(cts))
		for i := range vals {
			dest[i] = &vals[i]
		}
		for r.Next() {
			if err := r.Scan(dest...); err != nil {
				t.Fatal(err)
			}
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					vals[i] = string(b)
				}
			}
			rows = append(rows, fmt.Sprintf("%v", vals))
		}
		return types, rows, r.Err()
	}
	cols := "id, t, d, dt, tm, f, s, j, y"
	types, all, err := read("SELECT "+cols+" FROM sb WHERE id >= ?", 0) // streamed
	if err != nil {
		t.Fatal(err)
	}
	var whole []string
	for off := 0; off < 9000; off += 3000 { // pages under the streaming threshold
		pt, page, err := read("SELECT "+cols+" FROM sb WHERE id >= ? LIMIT 3000 OFFSET "+fmt.Sprint(off), 0)
		if err != nil {
			t.Fatal(err)
		}
		if pt != types {
			t.Fatalf("column types: streamed %q, whole %q", types, pt)
		}
		whole = append(whole, page...)
	}
	if len(all) != 9000 || strings.Join(all, "\n") != strings.Join(whole, "\n") {
		t.Fatalf("streamed rows (%d) differ from the rows sent whole (%d)", len(all), len(whole))
	}
	if !strings.Contains(types, "TINYINT DECIMAL DATETIME TIME DOUBLE") {
		t.Fatalf("column types %q: want the declared types", types)
	}

	// Typed by the first rows' values (integers), later rows text: sent
	// whole, with the text intact.
	_, mixed, err := read("SELECT id, IF(id < 5000, id, CONCAT('x', id)) FROM sb WHERE id >= ?", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(mixed) != 9000 || mixed[8999] != "[8999 x8999]" {
		t.Fatalf("mixed column: %d rows, last %q", len(mixed), mixed[len(mixed)-1])
	}

	// INT is a 32-bit column on the wire: row 7000's value cannot be sent
	// in it, and the streamed result (typed by rows that fit) ends there.
	_, got, err := read("SELECT id, v FROM sb WHERE id >= ?", 0)
	if err == nil || !strings.Contains(err.Error(), "does not fit") {
		t.Fatalf("after %d rows: error %v, want the misfit error", len(got), err)
	}
	if len(got) != 7000 {
		t.Fatalf("%d rows arrived before the misfit, want 7000", len(got))
	}
	var c int
	if err := db.QueryRow("SELECT COUNT(*) FROM sb WHERE id >= ?", 0).Scan(&c); err != nil || c != 9000 {
		t.Fatalf("the connection after the error: %d, %v", c, err)
	}
}
