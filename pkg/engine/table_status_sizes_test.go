package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// TABLES (and SHOW TABLE STATUS) left AVG_ROW_LENGTH, DATA_LENGTH,
// MAX_DATA_LENGTH, INDEX_LENGTH and DATA_FREE NULL, which administration
// tools show as an unknown size; MySQL reports numbers (16384 for an
// empty table). DATA_LENGTH and INDEX_LENGTH are now the trees' flushed
// sizes, ROW_FORMAT and CREATE_OPTIONS follow a declared ROW_FORMAT.
func TestTableStatusSizes(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "sz.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE small (id INT PRIMARY KEY, v VARCHAR(10), KEY kv (v)) ROW_FORMAT=COMPRESSED",
		"CREATE TABLE big (id INT PRIMARY KEY, v VARCHAR(100))",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2000; i += 100 {
		q := "INSERT INTO big VALUES "
		for j := i; j < i+100; j++ {
			if j > i {
				q += ","
			}
			q += "(" + itoa(j) + ", REPEAT('x', 80))"
		}
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	var rowFormat, opts string
	var avg, data, maxData, index, free int64
	if err := db.QueryRow(ctx, "SELECT ROW_FORMAT, CREATE_OPTIONS, AVG_ROW_LENGTH, DATA_LENGTH, MAX_DATA_LENGTH, INDEX_LENGTH, DATA_FREE FROM information_schema.TABLES WHERE TABLE_NAME = 'small'").
		Scan(&rowFormat, &opts, &avg, &data, &maxData, &index, &free); err != nil {
		t.Fatal(err)
	}
	if rowFormat != "Compressed" || opts != "row_format=COMPRESSED" || avg != 0 || data != 16384 || index != 16384 {
		t.Errorf("small: %s %q avg=%d data=%d index=%d", rowFormat, opts, avg, data, index)
	}
	if err := db.QueryRow(ctx, "SELECT AVG_ROW_LENGTH, DATA_LENGTH FROM information_schema.TABLES WHERE TABLE_NAME = 'big'").Scan(&avg, &data); err != nil {
		t.Fatal(err)
	}
	if data < 2000*80 || avg < 80 {
		t.Errorf("big: avg=%d data=%d", avg, data)
	}
}
