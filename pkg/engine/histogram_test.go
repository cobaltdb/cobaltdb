package engine

import (
	"context"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var lastUpdated = regexp.MustCompile(`"last-updated": "[^"]*"`)

// TestHistogramStatements: ANALYZE TABLE ... UPDATE|DROP HISTOGRAM build
// MySQL 8.4's singleton and equi-height histograms (its bucket algorithm,
// value encodings and messages), kept across a reopen and listed by
// information_schema.COLUMN_STATISTICS.
func TestHistogramStatements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx,
		"CREATE TABLE hh (id INT PRIMARY KEY AUTO_INCREMENT, v INT, s VARCHAR(10), e DECIMAL(5,2), en ENUM('x','y','z'), u INT UNIQUE, j JSON)",
		"INSERT INTO hh (v,s,e,en) VALUES (1,'a',1.5,'x'),(1,'b',2.25,'y'),(2,'c',3,'z'),(3,'c',3,'z'),(5,NULL,4,NULL),(8,'zz',5,'x'),(8,'Ab',6,'y'),(9,'q',7,'x'),(10,'r',8,'y'),(NULL,'s',9,'z')")
	got := queryRowsText(t, db, ctx, "ANALYZE TABLE hh UPDATE HISTOGRAM ON v, s, e, en, nope, id, u, j WITH 3 BUCKETS")
	want := "cobaltdb.hh,histogram,status,Histogram statistics created for column 'e'. " +
		"cobaltdb.hh,histogram,status,Histogram statistics created for column 'en'. " +
		"cobaltdb.hh,histogram,Error,The column 'id' is covered by a single-part unique index. " +
		"cobaltdb.hh,histogram,Error,The column 'j' has an unsupported data type. " +
		"cobaltdb.hh,histogram,Error,The column 'nope' does not exist. " +
		"cobaltdb.hh,histogram,status,Histogram statistics created for column 's'. " +
		"cobaltdb.hh,histogram,Error,The column 'u' is covered by a single-part unique index. " +
		"cobaltdb.hh,histogram,status,Histogram statistics created for column 'v'."
	if got != want {
		t.Fatalf("UPDATE HISTOGRAM:\n got %s\nwant %s", got, want)
	}
	check := func(db *DB) {
		t.Helper()
		hist := map[string]string{
			"v":  `{"buckets": [[1, 3, 0.4, 3], [5, 9, 0.8, 3], [10, 10, 0.9, 1]], "data-type": "int", "auto-update": false, "null-values": 0.1, "collation-id": 8, LU, "sampling-rate": 1.0, "histogram-type": "equi-height", "number-of-buckets-specified": 3}`,
			"s":  `{"buckets": [["base64:type254:YQ==", "base64:type254:Yg==", 0.3, 3], ["base64:type254:Yw==", "base64:type254:cQ==", 0.6, 2], ["base64:type254:cg==", "base64:type254:eno=", 0.9, 3]], "data-type": "string", "auto-update": false, "null-values": 0.1, "collation-id": 255, LU, "sampling-rate": 1.0, "histogram-type": "equi-height", "number-of-buckets-specified": 3}`,
			"e":  `{"buckets": [[1.50, 3.00, 0.4, 3], [4.00, 7.00, 0.8, 4], [8.00, 9.00, 1.0, 2]], "data-type": "decimal", "auto-update": false, "null-values": 0.0, "collation-id": 8, LU, "sampling-rate": 1.0, "histogram-type": "equi-height", "number-of-buckets-specified": 3}`,
			"en": `{"buckets": [[1, 0.3], [2, 0.6], [3, 0.9]], "data-type": "enum", "auto-update": false, "null-values": 0.1, "collation-id": 255, LU, "sampling-rate": 1.0, "histogram-type": "singleton", "number-of-buckets-specified": 3}`,
		}
		for col, want := range hist {
			rows, err := db.Query(ctx, "SELECT HISTOGRAM FROM information_schema.COLUMN_STATISTICS WHERE TABLE_NAME = 'hh' AND COLUMN_NAME = '"+col+"'")
			if err != nil {
				t.Fatal(err)
			}
			text := ""
			for rows.Next() {
				var v interface{}
				_ = rows.Scan(&v)
				text = toText(v)
			}
			_ = rows.Close()
			if lastUpdated.ReplaceAllString(text, "LU") != want {
				t.Errorf("%s histogram:\n got %s\nwant %s", col, text, want)
			}
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check(db)
	for _, c := range []struct{ q, want string }{
		{"ANALYZE TABLE hh DROP HISTOGRAM ON v, nope", "cobaltdb.hh,histogram,Error,The column 'nope' does not exist. cobaltdb.hh,histogram,status,Histogram statistics removed for column 'v'."},
		{"ANALYZE TABLE hh DROP HISTOGRAM ON v", "cobaltdb.hh,histogram,Error,No histogram statistics found for column 'v'."},
		{"ANALYZE TABLE hh, hh2 UPDATE HISTOGRAM ON v", ",histogram,Error,Only one table can be specified while modifying histogram statistics."},
		{"ANALYZE TABLE nonex UPDATE HISTOGRAM ON v", "cobaltdb.nonex,histogram,Error,Table 'cobaltdb.nonex' doesn't exist"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"ANALYZE TABLE hh UPDATE HISTOGRAM ON v WITH 0 BUCKETS", "Number of buckets value is out of range in 'ANALYZE TABLE'"},
		{"ANALYZE TABLE hh UPDATE HISTOGRAM ON v, v", "Duplicate column name 'v'"},
	} {
		if _, err := db.Exec(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", c.q, err)
		}
	}
	// MODIFY, RENAME and DROP COLUMN drop a column's histogram.
	execAll(t, db, ctx, "ALTER TABLE hh MODIFY e DECIMAL(6,2)", "ALTER TABLE hh RENAME COLUMN s TO s2")
	if got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME FROM information_schema.COLUMN_STATISTICS WHERE TABLE_NAME = 'hh'"); got != "en" {
		t.Errorf("after MODIFY and RENAME: %q", got)
	}
}
