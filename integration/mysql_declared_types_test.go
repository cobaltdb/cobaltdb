package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// Dates and JSON are stored as text, and result columns were declared by
// the Go types of their values, so a DATETIME column reached MySQL clients
// as a string column (no Date in Node's mysql2, no time.Time with
// go-sql-driver's parseTime, no Timestamp from Connector/J's getObject).
// information_schema reported DATETIME columns as "text" and VARCHAR(255)
// as "text" too. Columns now keep their declared type (ColumnDef.SQLType):
// result metadata uses it for temporal and JSON columns (the binary
// protocol sends temporal values packed), and information_schema shows it.
func TestMySQLDeclaredColumnTypes(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s&parseTime=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE ev (id INT PRIMARY KEY, at DATETIME, at6 DATETIME(6), day DATE, ts TIMESTAMP NULL, dur TIME, meta JSON, label VARCHAR(40), price DECIMAL(10,2), qty INT UNSIGNED)",
		`INSERT INTO ev VALUES (1, '2024-05-06 07:08:09', '2024-05-06 07:08:09.123456', '2024-05-06', NULL, '26:30:15', '{"a": 1}', '2024-01-01 00:00:00', 9.5, 3)`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	want := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	check := func(proto string, row *sql.Row) {
		t.Helper()
		var at, at6, day time.Time
		var ts sql.NullTime
		var dur, label string
		var meta []byte
		if err := row.Scan(&at, &at6, &day, &ts, &dur, &meta, &label); err != nil {
			t.Fatalf("%s: %v", proto, err)
		}
		if !at.Equal(want) || !at6.Equal(want.Add(123456*time.Microsecond)) || !day.Equal(time.Date(2024, 5, 6, 0, 0, 0, 0, time.UTC)) || ts.Valid {
			t.Errorf("%s: at %v, at6 %v, day %v, ts %v", proto, at, at6, day, ts)
		}
		if dur != "26:30:15" || string(meta) != `{"a": 1}` || label != "2024-01-01 00:00:00" {
			t.Errorf("%s: dur %q, meta %q, label %q", proto, dur, meta, label)
		}
	}
	const q = "SELECT at, at6, day, ts, dur, meta, label FROM ev WHERE id = "
	check("text protocol", db.QueryRowContext(ctx, q+"1"))
	check("binary protocol", db.QueryRowContext(ctx, q+"?", 1))

	rows, err := db.QueryContext(ctx, "SELECT e.at, e.label, e.meta FROM ev e")
	if err != nil {
		t.Fatal(err)
	}
	types, _ := rows.ColumnTypes()
	rows.Close()
	if len(types) != 3 || types[0].DatabaseTypeName() != "DATETIME" || types[1].DatabaseTypeName() != "VARCHAR" || types[2].DatabaseTypeName() != "JSON" {
		for _, ct := range types {
			t.Logf("%s: %s", ct.Name(), ct.DatabaseTypeName())
		}
		t.Error("result column types do not follow the declared types")
	}

	// INT UNSIGNED went as BIGINT (mysql2 returned "3"); MIN/MAX of a
	// column and CAST AS DATE/DATETIME/TIME were untyped strings.
	for _, proto := range []string{"text", "binary"} {
		q := "SELECT qty, MAX(at), MIN(day), CAST('2024-02-03' AS DATE), CAST(label AS DATETIME), MAX(label) FROM ev"
		var rows *sql.Rows
		if proto == "binary" {
			rows, err = db.QueryContext(ctx, q+" WHERE id = ? GROUP BY id", 1)
		} else {
			// qty is grouped through the primary key, as ONLY_FULL_GROUP_BY
			// (on in MySQL sessions) requires.
			rows, err = db.QueryContext(ctx, q+" GROUP BY id")
		}
		if err != nil {
			t.Fatal(err)
		}
		types, _ := rows.ColumnTypes()
		var names []string
		for _, ct := range types {
			names = append(names, ct.DatabaseTypeName())
		}
		var qty uint64
		var maxAt, minDay, castDay, castAt time.Time
		var maxLabel string
		if rows.Next() {
			if err := rows.Scan(&qty, &maxAt, &minDay, &castDay, &castAt, &maxLabel); err != nil {
				t.Errorf("%s: scan: %v", proto, err)
			}
		}
		rows.Close()
		if got := fmt.Sprint(names); got != "[UNSIGNED INT DATETIME DATE DATE DATETIME VARCHAR]" {
			t.Errorf("%s protocol: column types %s", proto, got)
		}
		if qty != 3 || !maxAt.Equal(want) || !castDay.Equal(time.Date(2024, 2, 3, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("%s protocol: qty %d, max %v, cast %v", proto, qty, maxAt, castDay)
		}
	}

	got := map[string]string{}
	rows, err = db.QueryContext(ctx, "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ev'")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var name, dataType, columnType string
		if err := rows.Scan(&name, &dataType, &columnType); err != nil {
			t.Fatal(err)
		}
		got[name] = dataType + " " + columnType
	}
	rows.Close()
	for col, w := range map[string]string{
		"id": "int int", "at": "datetime datetime", "at6": "datetime datetime(6)", "day": "date date",
		"ts": "timestamp timestamp", "dur": "time time", "meta": "json json", "label": "varchar varchar(40)",
		"price": "decimal decimal(10,2)", "qty": "int int unsigned",
	} {
		if got[col] != w {
			t.Errorf("information_schema %s: %q, want %q", col, got[col], w)
		}
	}
}
