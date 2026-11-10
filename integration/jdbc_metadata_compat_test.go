package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// What Connector/J's DatabaseMetaData reads, compared with MySQL 8.4 for
// the same schema: view columns had type text and were nullable (MySQL
// reports the columns they read), a TEXT column's octet length was
// 262140 (65535: TEXT's limit is in bytes), index CARDINALITY was NULL,
// and SHOW COLUMNS FROM t FROM db (getBestRowIdentifier) was a parse
// error.
func TestJDBCMetadataQueries(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE cust (id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, name VARCHAR(80) NOT NULL COMMENT 'customer name', email VARCHAR(120), KEY k_name (name))",
		"CREATE TABLE ord (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, cust_id INT UNSIGNED NOT NULL, total DECIMAL(10,2) NOT NULL, note TEXT)",
		"CREATE VIEW v_ord AS SELECT o.id, c.name, o.total, UPPER(c.email) AS mail FROM ord o JOIN cust c ON c.id = o.cust_id",
		"CREATE VIEW v_left AS SELECT c.name, o.total FROM cust c LEFT JOIN ord o ON o.cust_id = c.id",
		"INSERT INTO cust (name, email) VALUES ('Ann', 'a@x'), ('Bob', NULL)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT COLUMN_NAME, COLUMN_DEFAULT, IS_NULLABLE, DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, COLUMN_COMMENT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'v_ord' AND COLUMN_NAME <> 'mail' ORDER BY ORDINAL_POSITION",
			"id|0|NO|bigint|bigint|NULL|19|;name|NULL|NO|varchar|varchar(80)|80|NULL|customer name;total|NULL|NO|decimal|decimal(10,2)|NULL|10|"},
		{"SELECT COLUMN_NAME, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'v_left' ORDER BY ORDINAL_POSITION", "name|NO;total|YES"},
		{"SELECT CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ord' AND COLUMN_NAME = 'note'", "65535|65535"},
		{"SELECT INDEX_NAME, CARDINALITY FROM information_schema.STATISTICS WHERE TABLE_NAME = 'cust' ORDER BY INDEX_NAME", "k_name|2;PRIMARY|2"},
		{"SHOW COLUMNS FROM cust FROM somedb LIKE 'id'", "id|int unsigned|NO|PRI|NULL|auto_increment"},
		{"SHOW INDEX FROM somedb.cust WHERE Key_name = 'PRIMARY'", "cust|0|PRIMARY|1|id|A|2|NULL|NULL||BTREE|||YES|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}
