package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLTraditionalExplain pins EXPLAIN's MySQL format for MySQL
// protocol sessions: MySQL's twelve columns, one row per table read (the
// engine's plan tree was sent, which MySQL tools cannot parse), with the
// access type, key, key_len, ref and rows of the read path. Expected rows
// are MySQL 8.4's for the same tables, where the engine reads the same
// way. Also DESCRIBE t col, DESCRIBE SELECT and EXPLAIN t.
func TestMySQLTraditionalExplain(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	sess.SetMySQLExplain(true)
	ctx := engine.WithSession(context.Background(), sess)
	mustExec(t, db, ctx, "CREATE TABLE k (id INT PRIMARY KEY AUTO_INCREMENT, email VARCHAR(100) NOT NULL, org_id INT, score DECIMAL(5,1), UNIQUE KEY uq_email (email), KEY idx_org (org_id, score))")
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, kid INT, KEY(kid))")
	mustExec(t, db, ctx, "INSERT INTO k (email, org_id, score) VALUES ('a',1,1),('b',1,2),('c',2,3),('d',3,4)")
	mustExec(t, db, ctx, "INSERT INTO c VALUES (1,1),(2,2)")
	checks := []struct{ sql, want string }{
		{"EXPLAIN SELECT * FROM k WHERE id = 2", "1|SIMPLE|k|NULL|const|PRIMARY|PRIMARY|4|const|1|100.00|NULL"},
		{"EXPLAIN SELECT * FROM k WHERE email = 'b'", "1|SIMPLE|k|NULL|const|uq_email|uq_email|402|const|1|100.00|NULL"},
		{"EXPLAIN SELECT * FROM k WHERE org_id = 1", "1|SIMPLE|k|NULL|ref|idx_org|idx_org|5|const|2|100.00|NULL"},
		{"EXPLAIN SELECT * FROM k", "1|SIMPLE|k|NULL|ALL|NULL|NULL|NULL|NULL|4|100.00|NULL"},
		{"EXPLAIN SELECT 1", "1|SIMPLE|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|No tables used"},
		{"EXPLAIN SELECT * FROM k LEFT JOIN c ON c.kid = k.id",
			"1|SIMPLE|k|NULL|ALL|NULL|NULL|NULL|NULL|4|100.00|NULL;1|SIMPLE|c|NULL|ref|kid|kid|5|dfx.k.id|1|100.00|NULL"},
		{"EXPLAIN UPDATE k SET score = 1 WHERE id = 1", "1|UPDATE|k|NULL|range|PRIMARY|PRIMARY|4|const|1|100.00|Using where"},
		{"EXPLAIN DELETE FROM k WHERE org_id = 5", "1|DELETE|k|NULL|range|idx_org|idx_org|5|const|1|100.00|Using where"},
		{"EXPLAIN INSERT INTO c VALUES (5,5)", "1|INSERT|c|NULL|ALL|NULL|NULL|NULL|NULL|NULL|NULL|NULL"},
		{"DESCRIBE SELECT * FROM k WHERE id = 2", "1|SIMPLE|k|NULL|const|PRIMARY|PRIMARY|4|const|1|100.00|NULL"},
		{"DESCRIBE k email", "email|varchar(100)|NO|UNI|NULL|"},
		{"DESC k 'e%'", "email|varchar(100)|NO|UNI|NULL|"},
		{"EXPLAIN c", "id|int|NO|PRI|NULL|;kid|int|YES|MUL|NULL|"},
	}
	mustExec(t, db, ctx, "USE dfx")
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
	// Without the MySQL format (the embedded API) EXPLAIN keeps the plan tree.
	plain := context.Background()
	if got := rowsToStr(t, db, plain, "EXPLAIN SELECT * FROM k WHERE id = 2"); got == "1|SIMPLE|k|NULL|const|PRIMARY|PRIMARY|4|const|1|100.00|NULL" {
		t.Errorf("embedded EXPLAIN switched format: %s", got)
	}
}
