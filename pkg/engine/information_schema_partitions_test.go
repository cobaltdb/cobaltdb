package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Atlas 0.3x inspects partitions with a query of PARTITION_DESCRIPTION
// (and MySQL's other PARTITIONS columns), which failed with "Unknown
// column"; the table had no rows either. MySQL lists one row per
// partition and a row of NULL partition columns for other tables.
func TestInformationSchemaPartitions(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE plain (id INT PRIMARY KEY)",
		"CREATE TABLE parted (id INT PRIMARY KEY) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT TABLE_NAME, PARTITION_NAME, PARTITION_ORDINAL_POSITION, PARTITION_METHOD, "+
		"PARTITION_EXPRESSION, PARTITION_DESCRIPTION, SUBPARTITION_NAME FROM information_schema.PARTITIONS "+
		"WHERE TABLE_NAME IN ('plain', 'parted') ORDER BY TABLE_NAME, PARTITION_ORDINAL_POSITION")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		vals := make([]interface{}, 7)
		ptrs := make([]interface{}, 7)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			if v == nil {
				parts[i] = "NULL"
			} else {
				parts[i] = fmt.Sprint(v)
			}
		}
		got = append(got, strings.Join(parts, "|"))
	}
	want := "parted|p0|1|RANGE|`id`|10|NULL;parted|p1|2|RANGE|`id`|20|NULL;plain|NULL|NULL|NULL|NULL|NULL|NULL"
	if strings.Join(got, ";") != want {
		t.Errorf("PARTITIONS:\n got %s\nwant %s", strings.Join(got, ";"), want)
	}
}
