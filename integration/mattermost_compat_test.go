package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// Statement shapes from Mattermost 9.11's migrations and store, each of
// which failed (expected values are MySQL 8.4's):
//   - ALTER TABLE t ADD CONSTRAINT UNIQUE KEY name (...): no symbol.
//   - a migration file opening with a /* comment */ before CREATE
//     PROCEDURE was split inside the body (multi-statement COM_QUERY).
//   - SELECT @v := COUNT(*) inside a procedure body.
//   - CREATE INDEX ... LOCK=NONE / ALGORITHM=INPLACE, DROP INDEX ... LOCK=.
//   - DELETE FROM tm USING ThreadMemberships AS tm JOIN ...
//   - UPDATE IGNORE / DELETE IGNORE (the Playbooks plugin).
//   - COALESCE(MAX(bigint), 0) came back as a float, which the Go driver
//     refuses to scan into int64.
//   - a prepared statement with LIMIT ? in a derived table failed at
//     PREPARE (the column probe ran with NULL parameters).
func TestMattermostStatementShapes(t *testing.T) {
	edb, err := engine.Open(t.TempDir()+"/mm.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/app?multiStatements=true&timeout=3s&readTimeout=20s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	exec := func(q string, args ...interface{}) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rowsOf := func(q string, args ...interface{}) string {
		t.Helper()
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, v.String)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}

	exec("CREATE TABLE s1 (Id varchar(26) NOT NULL, UserId varchar(26), ChannelId varchar(26), PRIMARY KEY (Id))")
	exec("ALTER TABLE s1 ADD CONSTRAINT UNIQUE KEY UserId(UserId, ChannelId)")
	if got := rowsOf("SELECT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 's1' AND SEQ_IN_INDEX = 1 ORDER BY 1"); got != "PRIMARY|UserId" {
		t.Errorf("indexes = %q", got)
	}

	exec("CREATE TABLE cm (id INT PRIMARY KEY, n INT)")
	exec("INSERT INTO cm VALUES (1, NULL), (2, 5), (3, NULL)")
	exec(`/* fixes the counts */
CREATE PROCEDURE p1 ()
BEGIN
	DECLARE e INT;
	SET @c := 0;
	SELECT COUNT(*) FROM cm WHERE n IS NULL INTO e;
	IF(e > 0) THEN
		SELECT @c := COUNT(*) FROM cm WHERE n IS NULL;
	END IF;
	IF(@c > 0) THEN
		UPDATE cm SET n = 0 WHERE n IS NULL;
	END IF;
END;
	CALL p1 ();
	DROP PROCEDURE IF EXISTS p1;`)
	if got := rowsOf("SELECT @c, (SELECT COUNT(*) FROM cm WHERE n = 0)"); got != "2 2" {
		t.Errorf("procedure user variable: %q, want 2 2", got)
	}

	exec("CREATE INDEX i1 ON cm (n, id) LOCK=NONE")
	exec("CREATE INDEX i2 USING BTREE ON cm (n) ALGORITHM=INPLACE LOCK=NONE")
	exec("DROP INDEX i1 ON cm LOCK=NONE")

	exec("CREATE TABLE tmm (UserId INT, PostId INT, PRIMARY KEY (UserId, PostId))")
	exec("CREATE TABLE th (PostId INT PRIMARY KEY, ChannelId INT)")
	exec("CREATE TABLE cmem (UserId INT, ChannelId INT)")
	exec("INSERT INTO tmm VALUES (1, 10), (1, 11), (2, 10)")
	exec("INSERT INTO th VALUES (10, 100), (11, 101)")
	exec("INSERT INTO cmem VALUES (1, 100), (2, 101)")
	exec("DELETE FROM tm USING tmm AS tm JOIN th ON th.PostId = tm.PostId WHERE (tm.UserId, th.ChannelId) NOT IN (SELECT UserId, ChannelId FROM cmem)")
	if got := rowsOf("SELECT UserId, PostId FROM tmm"); got != "1 10" {
		t.Errorf("DELETE ... USING alias: %q, want 1 10", got)
	}

	exec("CREATE TABLE kv (PluginId VARCHAR(10), PKey VARCHAR(10), PValue TEXT, PRIMARY KEY (PluginId, PKey))")
	exec("INSERT INTO kv VALUES ('a', 'k1', 'v1'), ('a', 'k2', 'v2'), ('b', 'k1', 'x')")
	exec("UPDATE IGNORE kv SET PluginId = 'b' WHERE PluginId = 'a'")
	exec("CREATE TABLE par (id INT PRIMARY KEY)")
	exec("CREATE TABLE chi (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES par (id))")
	exec("INSERT INTO par VALUES (1), (2), (3)")
	exec("INSERT INTO chi VALUES (10, 1), (11, 3)")
	exec("DELETE IGNORE FROM par WHERE id < 10")
	if got := rowsOf("SELECT PluginId, PKey, PValue FROM kv ORDER BY 1, 2"); got != "a k1 v1|b k1 x|b k2 v2" {
		t.Errorf("UPDATE IGNORE: %q", got)
	}
	if got := rowsOf("SELECT id FROM par ORDER BY id"); got != "1|3" {
		t.Errorf("DELETE IGNORE: %q, want 1|3", got)
	}

	exec("CREATE TABLE posts (Id VARCHAR(26) PRIMARY KEY, ChannelId VARCHAR(26), CreateAt BIGINT)")
	exec("INSERT INTO posts VALUES ('a', 'c', 1794104525243), ('b', 'c', 1794104525244)")
	var max int64
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(Posts.CreateAt), 0) FROM posts AS Posts WHERE ChannelId = ?", "c").Scan(&max); err != nil || max != 1794104525244 {
		t.Errorf("COALESCE(MAX(...), 0) = %d, %v", max, err)
	}
	if got := rowsOf("SELECT q.Id FROM (SELECT Id FROM posts WHERE ChannelId = ? ORDER BY CreateAt DESC LIMIT ? OFFSET ?) q ORDER BY q.Id", "c", 10, 0); got != "a|b" {
		t.Errorf("derived LIMIT ?: %q, want a|b", got)
	}
}
