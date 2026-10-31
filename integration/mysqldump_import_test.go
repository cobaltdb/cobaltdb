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
	_ "github.com/go-sql-driver/mysql"
)

// mysqldumpSample is shaped like mysqldump output: executable comments,
// LOCK TABLES, DISABLE KEYS, MySQL column/table syntax, and a child table
// dumped (alphabetically) before its parent under FOREIGN_KEY_CHECKS=0.
const mysqldumpSample = "/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;\n" +
	"/*!40101 SET NAMES utf8mb4 */;\n" +
	"/*!40014 SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0 */;\n" +
	"DROP TABLE IF EXISTS `comments`;\n" +
	"CREATE TABLE `comments` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `post_id` int unsigned NOT NULL,\n" +
	"  `body` text COLLATE utf8mb4_unicode_ci,\n" +
	"  `status` enum('visible','hidden') NOT NULL DEFAULT 'visible',\n" +
	"  `created_at` timestamp NULL DEFAULT CURRENT_TIMESTAMP,\n" +
	"  PRIMARY KEY (`id`) USING BTREE,\n" +
	"  KEY `post_id` (`post_id`),\n" +
	"  CONSTRAINT `comments_post_fk` FOREIGN KEY (`post_id`) REFERENCES `posts` (`id`) ON DELETE CASCADE\n" +
	") ENGINE=InnoDB AUTO_INCREMENT=3 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;\n" +
	"LOCK TABLES `comments` WRITE;\n" +
	"/*!40000 ALTER TABLE `comments` DISABLE KEYS */;\n" +
	"INSERT INTO `comments` VALUES (1,10,'first','visible','2024-01-01 10:00:00'),(2,10,'it''s \\\"quoted\\\"','hidden',NULL);\n" +
	"/*!40000 ALTER TABLE `comments` ENABLE KEYS */;\n" +
	"UNLOCK TABLES;\n" +
	"DROP TABLE IF EXISTS `posts`;\n" +
	"CREATE TABLE `posts` (\n" +
	"  `id` int unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `title` varchar(255) NOT NULL,\n" +
	"  `updated_at` datetime DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  UNIQUE KEY `posts_title_unique` (`title`(191)),\n" +
	"  KEY `post_id` (`id`),\n" +
	"  FULLTEXT KEY `ft_title` (`title`)\n" +
	") ENGINE=InnoDB AUTO_INCREMENT=11 DEFAULT CHARSET=utf8mb4;\n" +
	"LOCK TABLES `posts` WRITE;\n" +
	"INSERT INTO `posts` VALUES (10,'hello',NULL);\n" +
	"UNLOCK TABLES;\n" +
	"/*!40014 SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS */;\n" +
	"/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;\n"

// TestMySQLDumpImports: a mysqldump file did not import at all (executable
// comments were "empty statements", LOCK TABLES, unsigned, enum, in-table
// KEY definitions and table options were parse errors, and
// FOREIGN_KEY_CHECKS=0 was ignored, so a child table dumped before its
// parent was rejected).
func TestMySQLDumpImports(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("admin@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx) // one session, like the mysql client
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	for _, stmt := range strings.Split(mysqldumpSample, ";\n") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	query := func(q string) string {
		t.Helper()
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			return "ERR: " + err.Error()
		}
		defer rows.Close()
		var out []string
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "SCANERR: " + err.Error()
			}
			var cells []string
			for _, v := range vals {
				if v.Valid {
					cells = append(cells, v.String)
				} else {
					cells = append(cells, "NULL")
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";")
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT id, post_id, body, status FROM comments ORDER BY id", `1|10|first|visible;2|10|it's "quoted"|hidden`},
		{"SELECT title FROM posts", "hello"},
	} {
		if got := query(tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// The dump restored FOREIGN_KEY_CHECKS: a dangling child is rejected
	// and deleting the parent cascades again.
	if _, err := conn.ExecContext(ctx, "INSERT INTO comments (post_id, body) VALUES (99, 'x')"); err == nil {
		t.Error("FOREIGN_KEY_CHECKS stayed off after the dump restored it")
	}
	// Constraints from the MySQL syntax are enforced.
	for _, bad := range []string{
		"INSERT INTO comments (post_id, body, status) VALUES (10, 'x', 'bogus')", // enum
		"INSERT INTO posts (id, title) VALUES (-1, 'neg')",                       // unsigned
		"INSERT INTO posts (title) VALUES ('hello')",                             // UNIQUE KEY
	} {
		if _, err := conn.ExecContext(ctx, bad); err == nil {
			t.Errorf("%s succeeded, want a constraint error", bad)
		}
	}
	// AUTO_INCREMENT=3 carries on after the dumped rows. The failed inserts
	// above may each have used a value (MySQL leaves such gaps too: 4 here),
	// so the id is 3 or more.
	if _, err := conn.ExecContext(ctx, "INSERT INTO comments (post_id, body) VALUES (10, 'third')"); err != nil {
		t.Fatal(err)
	}
	if got := query("SELECT id >= 3 FROM comments WHERE body = 'third'"); got != "1" && got != "true" {
		t.Errorf("next AUTO_INCREMENT id >= 3: %q", got)
	}
	if _, err := conn.ExecContext(ctx, "DELETE FROM posts WHERE id = 10"); err != nil {
		t.Fatal(err)
	}
	if got := query("SELECT COUNT(*) FROM comments"); got != "0" {
		t.Errorf("comments after deleting the parent = %q, want 0 (ON DELETE CASCADE)", got)
	}
}
