package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Column and table COMMENTs were parsed and dropped, so SHOW CREATE TABLE,
// SHOW FULL COLUMNS and information_schema lost them (and a dump and
// restore too). SHOW CREATE TABLE also wrote numeric defaults bare
// (MySQL: DEFAULT '0', DECIMAL defaults to their scale), CURRENT_TIMESTAMP
// as CURRENT_TIMESTAMP(), a nullable TIMESTAMP without NULL, and left out
// an explicit ON UPDATE RESTRICT. Expected text is MySQL 8.4's.
func TestShowCreateTableDetailsAndComments(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE d (a INT DEFAULT 0, b DECIMAL(5,2) DEFAULT 1.5, c VARCHAR(5) DEFAULT 'x', e DOUBLE DEFAULT -2, f DATETIME DEFAULT '2024-01-01 00:00:00', g TIMESTAMP NULL, h TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, i INT DEFAULT NULL, k BOOLEAN DEFAULT TRUE) COLLATE=utf8mb4_0900_ai_ci",
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE r (id INT, pid INT, CONSTRAINT r_fk FOREIGN KEY (pid) REFERENCES p(id) ON DELETE NO ACTION ON UPDATE RESTRICT) COLLATE=utf8mb4_0900_ai_ci",
		"CREATE TABLE acct (id INT PRIMARY KEY, email VARCHAR(50) NOT NULL COMMENT 'login', note TEXT) COMMENT='accounts' COLLATE=utf8mb4_0900_ai_ci",
		"ALTER TABLE acct MODIFY note TEXT COMMENT 'it''s a note'",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	for _, c := range []struct{ sql, want string }{
		{"SHOW CREATE TABLE d", "d CREATE TABLE `d` (\n  `a` int DEFAULT '0',\n  `b` decimal(5,2) DEFAULT '1.50',\n  `c` varchar(5) DEFAULT 'x',\n  `e` double DEFAULT '-2',\n  `f` datetime DEFAULT '2024-01-01 00:00:00',\n  `g` timestamp NULL DEFAULT NULL,\n  `h` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  `i` int DEFAULT NULL,\n  `k` tinyint(1) DEFAULT '1'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"},
		{"SHOW CREATE TABLE r", "r CREATE TABLE `r` (\n  `id` int DEFAULT NULL,\n  `pid` int DEFAULT NULL,\n  KEY `r_fk` (`pid`),\n  CONSTRAINT `r_fk` FOREIGN KEY (`pid`) REFERENCES `p` (`id`) ON UPDATE RESTRICT\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"},
		{"SHOW CREATE TABLE acct", "acct CREATE TABLE `acct` (\n  `id` int NOT NULL,\n  `email` varchar(50) NOT NULL COMMENT 'login',\n  `note` text COMMENT 'it''s a note',\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='accounts'"},
		{"SELECT COLUMN_NAME, COLUMN_COMMENT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'acct' AND COLUMN_COMMENT <> '' ORDER BY ORDINAL_POSITION", "email login|note it's a note"},
		{"SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_NAME = 'acct'", "accounts"},
		// SHOW INDEX/KEYS ... WHERE was a parse error.
		{"SHOW KEYS FROM acct WHERE Non_unique = 0", "acct 0 PRIMARY 1 id A 0 <nil> <nil>  BTREE   YES <nil>"},
		{"SHOW INDEX FROM r WHERE Key_name LIKE 'r\\_%' AND Seq_in_index = 1", "r 1 r_fk 1 pid A 0 <nil> <nil> YES BTREE   YES <nil>"},
	} {
		if got := query(c.sql); got != c.want {
			t.Errorf("%s\n got %q\nwant %q", c.sql, got, c.want)
		}
	}
}
