package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A server started with -default-collation utf8mb4_0900_ai_ci creates its
// tables with that collation but reported utf8mb4_bin as the database's
// default (@@collation_database, SCHEMATA, SHOW CREATE DATABASE), so
// Directus warned at every start that no table matched the database's
// default collation. Expected values are MySQL 8.4's for a database
// created with that default.
func TestDatabaseDefaultCollationIsReported(t *testing.T) {
	for _, tc := range []struct {
		collation string
		want      string
	}{
		{"utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"},
		{"", "utf8mb4_bin"},
	} {
		opts := engine.DefaultOptions()
		opts.InMemory = true
		opts.DefaultCollation = tc.collation
		db, err := engine.Open(":memory:", opts)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(10))")
		for q, want := range map[string]string{
			"SELECT @@collation_database, @@collation_server, @@session.collation_connection":                                           tc.want + tc.want + tc.want,
			"SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = DATABASE()": "utf8mb4" + tc.want,
			"SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_NAME = 't'":                                              tc.want,
			"SELECT VARIABLE_VALUE FROM information_schema.SESSION_VARIABLES WHERE VARIABLE_NAME = 'collation_database'":                tc.want,
			"SHOW CREATE DATABASE cobaltdb": "cobaltdbCREATE DATABASE `cobaltdb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE " + tc.want + " */ /*!80016 DEFAULT ENCRYPTION='N' */",
		} { // idxDiffRows writes a row's strings without separators
			got, err := idxDiffRows(db, ctx, q, nil)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			if got != want {
				t.Errorf("default collation %q: %s = %q, want %q", tc.collation, q, got, want)
			}
		}
		db.Close()
	}
}

// MySQL 8 lists a table's COLUMNS and STATISTICS rows by name (ignoring
// case) when the query has no ORDER BY, since it reads them through the
// data dictionary's (table, name) keys; CobaltDB listed them by position.
// Directus showed fields in that order. Expected values are MySQL 8.4's.
func TestInformationSchemaNaturalOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE zt (Zc INT PRIMARY KEY, ac INT, Bc INT, _x INT, KEY Kz (Zc), KEY ka (ac), UNIQUE KEY Ab (Bc))")
	mustExec(t, db, ctx, "CREATE TABLE At1 (b INT, a INT)")
	for q, want := range map[string]string{
		"SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME IN ('zt', 'At1')":     "At1|a;At1|b;zt|_x;zt|ac;zt|Bc;zt|Zc",
		"SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'zt'":            "Ab|Bc;ka|ac;Kz|Zc;PRIMARY|Zc",
		"SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'zt' ORDER BY ORDINAL_POSITION": "Zc;ac;Bc;_x",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	rows, err := db.Query(ctx, "SHOW COLUMNS FROM zt")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var fields []string
	for rows.Next() {
		v := make([]interface{}, len(rows.Columns()))
		p := make([]interface{}, len(v))
		for i := range v {
			p[i] = &v[i]
		}
		if err := rows.Scan(p...); err != nil {
			t.Fatal(err)
		}
		fields = append(fields, fmt.Sprint(v[0]))
	}
	if got := strings.Join(fields, ","); got != "Zc,ac,Bc,_x" {
		t.Errorf("SHOW COLUMNS = %s, want the columns by position", got)
	}
}
