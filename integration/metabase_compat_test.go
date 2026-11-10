package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// A view body may be a parenthesized query or a WITH query, as in MySQL;
// both were parse errors, so Metabase's migrations (its instance
// analytics views v_audit_log and v_subscriptions) stopped there. The
// views must also work after a reopen. Expected values are MySQL 8.4's.
func TestViewBodiesWithParenthesesAndCTEs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v.db")
	open := func() *engine.DB {
		db, err := engine.Open(path, engine.DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE audit_log (id INT PRIMARY KEY, topic VARCHAR(20), model VARCHAR(20), model_id INT)",
		"INSERT INTO audit_log VALUES (1, 'card-create', 'Card', 5), (2, 'card-read', 'Card', 5), (3, 'pulse-delete', 'Dataset', NULL)",
		"CREATE TABLE pulse (id INT PRIMARY KEY, name VARCHAR(20))",
		"CREATE TABLE recipient (pulse_id INT, email VARCHAR(30))",
		"INSERT INTO pulse VALUES (1, 'daily'), (2, 'weekly')",
		"INSERT INTO recipient VALUES (1, 'a@x'), (1, 'b@x'), (2, 'c@x')",
		`create or replace view v_audit_log as
(
select id,
       case when topic = 'pulse-delete' then 'subscription-delete' else topic end as topic,
       lower(model) as entity_type,
       case when model_id is null then null else (concat(lower(model), '_', model_id)) end as entity_qualified_id -- a comment
from audit_log
where topic not in ('card-read', 'card-query')
    )`,
		`create or replace view v_subs as
with agg as (
    select pulse_id, group_concat(email order by email) as recipients
    from recipient
    group by pulse_id
)
select pulse.id as entity_id, concat('pulse_', pulse.id) as qid, agg.recipients
from pulse left join agg on pulse.id = agg.pulse_id`,
		"CREATE VIEW v_cols (a, b) AS (SELECT id, topic FROM audit_log WHERE id = 1)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	check := func(db *engine.DB) {
		t.Helper()
		for _, tc := range []struct{ q, want string }{
			{"SELECT id, topic, entity_type, entity_qualified_id FROM v_audit_log ORDER BY id", "1|card-create|card|card_5;3|subscription-delete|dataset|NULL"},
			{"SELECT entity_id, qid, recipients FROM v_subs ORDER BY entity_id", "1|pulse_1|a@x,b@x;2|pulse_2|c@x"},
			{"SELECT a, b FROM v_cols", "1|card-create"},
			{"SELECT COUNT(*) FROM v_subs WHERE recipients LIKE '%b@x%'", "1"},
		} {
			if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
				t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
			}
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	defer func() { _ = db.Close() }()
	check(db)
}

// WITH RECURSIVE ... UPDATE / DELETE: the CTEs are materialized, then the
// statement runs over their rows (it was refused: "WITH RECURSIVE is not
// supported with UPDATE"), as in Metabase's migration that propagates
// archive_operation_id to descendants of archived collections. Expected
// values are MySQL 8.4's.
func TestWithRecursiveUpdateAndDelete(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE collection (id INT PRIMARY KEY, location VARCHAR(50), archived BOOL, archived_directly BOOL, archive_operation_id CHAR(36))",
		"INSERT INTO collection VALUES (1, '/', true, true, 'op-1'), (2, '/1/', true, NULL, NULL), (3, '/1/2/', true, NULL, NULL), (4, '/', false, NULL, NULL), (5, '/4/', true, true, 'op-5'), (6, '/4/5/', true, NULL, NULL), (7, '/4/', false, NULL, NULL)",
		`WITH RECURSIVE Ancestors (id, archived, archived_directly, archive_operation_id, location) AS (
  SELECT id, archived, archived_directly, archive_operation_id, location FROM collection
  WHERE archived_directly = true AND archived = true
  UNION ALL
  SELECT collection.id, collection.archived, collection.archived_directly, parent.archive_operation_id, collection.location
  FROM Ancestors parent JOIN collection ON collection.location = concat(parent.location, parent.id, '/')
  WHERE collection.archived = true
)
UPDATE collection
JOIN Ancestors ancestor ON collection.id = ancestor.id
SET collection.archive_operation_id = ancestor.archive_operation_id, collection.archived_directly = false
WHERE collection.archive_operation_id IS NULL AND collection.archived = true`,
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, archived_directly, archive_operation_id FROM collection ORDER BY id"), "1|1|op-1;2|0|op-1;3|0|op-1;4|NULL|NULL;5|1|op-5;6|0|op-5;7|NULL|NULL"; got != want {
		t.Fatalf("after UPDATE:\n got %s\nwant %s", got, want)
	}
	if _, err := db.Exec(ctx, "WITH RECURSIVE sub (id) AS (SELECT 4 UNION ALL SELECT c.id FROM collection c JOIN sub ON c.location LIKE concat('%/', sub.id, '/')) DELETE FROM collection WHERE id IN (SELECT id FROM sub)"); err != nil {
		t.Fatal(err)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id FROM collection ORDER BY id"), "1;2;3"; got != want {
		t.Fatalf("after DELETE: got %s, want %s", got, want)
	}
	// A CTE with no rows changes nothing.
	if _, err := db.Exec(ctx, "WITH RECURSIVE none (id) AS (SELECT id FROM collection WHERE id < 0 UNION ALL SELECT id + 1 FROM none WHERE id < 3) UPDATE collection SET location = 'x' WHERE id IN (SELECT id FROM none)"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM collection WHERE location = 'x'"); got != "0" {
		t.Fatalf("empty CTE: %s rows changed", got)
	}
}

// An UPDATE or DELETE whose candidate rows come from an index recorded a
// read of every candidate, matching its WHERE or not, so its COMMIT failed
// whenever another transaction changed any of them. With Quartz's
// (SCHED_NAME, TRIGGER_STATE) index every waiting trigger was a candidate:
// Metabase's scheduler failed to commit "acquire trigger" transactions
// whenever another job's trigger changed. Only rows the statement changes
// are read-modify-write reads; MySQL commits all of these.
func TestIndexCandidatesOutsideWhereDoNotConflict(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "q.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE trg (id INT PRIMARY KEY, sched VARCHAR(20) NOT NULL, name VARCHAR(20) NOT NULL, state VARCHAR(10) NOT NULL, KEY idx_state (sched, state))",
		"INSERT INTO trg VALUES (1, 'S', 'a', 'WAITING'), (2, 'S', 'b', 'WAITING'), (3, 'S', 'c', 'WAITING'), (4, 'S', 'd', 'WAITING')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ mine, other string }{
		{"UPDATE trg SET state = 'ACQUIRED' WHERE sched = 'S' AND state = 'WAITING' AND name = 'a'",
			"UPDATE trg SET state = 'ACQUIRED' WHERE id = 2"},
		{"DELETE FROM trg WHERE sched = 'S' AND state = 'WAITING' AND name = 'c'",
			"DELETE FROM trg WHERE id = 4"},
	} {
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		res, err := tx.Exec(ctx, tc.mine)
		if err != nil {
			t.Fatal(err)
		}
		if res.RowsAffected != 1 {
			t.Fatalf("%s: %d rows", tc.mine, res.RowsAffected)
		}
		// Another connection: transaction state is bound to the goroutine.
		other := make(chan error, 1)
		go func() {
			_, err := db.Exec(ctx, tc.other)
			other <- err
		}()
		if err := <-other; err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("%s, then %s committed elsewhere: COMMIT failed: %v", tc.mine, tc.other, err)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, state FROM trg ORDER BY id"); got != "1|ACQUIRED;2|ACQUIRED" {
		t.Fatalf("rows: %s", got)
	}

	// A row the statement does change still conflicts.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE trg SET name = 'z' WHERE sched = 'S' AND state = 'ACQUIRED' AND name = 'a'"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(ctx, "UPDATE trg SET name = 'y' WHERE id = 1")
		done <- err
	}()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT name FROM trg WHERE id = 1"); got != "y" {
		t.Fatalf("row 1: %s, want the later writer's y", got)
	}
}

// A derived set operation's columns are typed from their branches, a NULL
// branch matching any type, as in MySQL: `SELECT * FROM (SELECT ... UNION
// ALL SELECT ...) x` sent its DATETIME columns as strings, and Metabase's
// search (a union of every model) failed comparing them as times. A
// top-level union with a NULL branch keeps the other branch's type too.
func TestSetOperationColumnTypes(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE ta (id INT PRIMARY KEY, ts DATETIME, d DATE)",
		"CREATE TABLE tb (id INT PRIMARY KEY, ts DATETIME, d DATE)",
		"INSERT INTO ta VALUES (1, '2024-01-02 03:04:05', '2024-01-02')",
		"INSERT INTO tb VALUES (2, '2025-01-02 03:04:05', '2025-01-02')",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT * FROM (SELECT ts, d FROM ta UNION ALL SELECT ts, d FROM tb) x", "DATETIME DATE"},
		{"SELECT * FROM (SELECT ts, NULL AS d FROM ta UNION ALL SELECT ts, d FROM tb) x", "DATETIME DATE"},
		{"SELECT * FROM (SELECT 'a' AS m, ts FROM ta UNION ALL SELECT 'b', NULL FROM tb) x", "VARCHAR DATETIME"},
		{"SELECT ts FROM ta UNION ALL SELECT NULL FROM tb", "DATETIME"},
	} {
		rows, err := db.QueryContext(ctx, tc.q)
		if err != nil {
			t.Fatal(tc.q, err)
		}
		types, err := rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, ct := range types {
			names = append(names, ct.DatabaseTypeName())
		}
		_ = rows.Close()
		if got := strings.Join(names, " "); got != tc.want {
			t.Errorf("%s: types %s, want %s", tc.q, got, tc.want)
		}
	}
}

// BIT(n) columns are sent as MySQL's BIT type with each value's bytes
// (b'1' is "\x01"), as JDBC expects to read BIT(1) as a Boolean. They went
// out as integers, and Metabase (Clojure, where 0 is truthy) treated every
// user created through its API as a superuser and made them an
// administrator.
func TestBitColumnsAreSentAsBits(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE core_user (id INT PRIMARY KEY, is_superuser BIT(1) NOT NULL DEFAULT b'0', mask BIT(10))",
		"INSERT INTO core_user VALUES (1, b'1', b'1010101010'), (2, 0, NULL)",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, mode := range []string{"text", "prepared"} {
		q := "SELECT id, is_superuser, mask FROM core_user ORDER BY id"
		var rows *sql.Rows
		if mode == "text" {
			rows, err = db.QueryContext(ctx, q)
		} else {
			rows, err = db.QueryContext(ctx, q+" LIMIT ?", 10)
		}
		if err != nil {
			t.Fatal(err)
		}
		types, err := rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}
		if got := types[1].DatabaseTypeName(); got != "BIT" {
			t.Errorf("%s: is_superuser type %s, want BIT", mode, got)
		}
		var got []string
		for rows.Next() {
			var id int
			var su, mask []byte
			if err := rows.Scan(&id, &su, &mask); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprintf("%d:%x:%x", id, su, mask))
		}
		_ = rows.Close()
		if want := "1:01:02aa 2:00:"; strings.Join(got, " ") != want {
			t.Errorf("%s: got %s, want %s", mode, strings.Join(got, " "), want)
		}
	}
}

// A derived table may hold a WITH query, `FROM (WITH c AS (...) SELECT
// ...) x`, as in MySQL; it was a parse error ("expected SELECT after '('").
// Non-recursive CTEs are inlined. Expected values are MySQL 8.4's.
func TestDerivedTableWithCTE(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE d (n INT PRIMARY KEY, g INT)",
		"INSERT INTO d VALUES (1, 1), (2, 1), (3, 2)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT * FROM (WITH c AS (SELECT g, COUNT(*) k FROM d GROUP BY g) SELECT g, k FROM c) x ORDER BY g", "1|2;2|1"},
		{"SELECT x.k FROM d JOIN (WITH c AS (SELECT g, COUNT(*) k FROM d GROUP BY g) SELECT g, k FROM c) x ON x.g = d.g ORDER BY d.n", "2;2;1"},
		{"SELECT * FROM (WITH a AS (SELECT n FROM d WHERE n > 1), b AS (SELECT n * 10 AS m FROM a) SELECT m FROM b) y ORDER BY m", "20;30"},
		{"SELECT COUNT(*) FROM (WITH c AS (SELECT * FROM d) SELECT c.n FROM c UNION ALL SELECT n FROM d) z", "6"},
		{"SELECT n FROM d WHERE n IN (SELECT n FROM (WITH c AS (SELECT n FROM d WHERE g = 1) SELECT n FROM c) w) ORDER BY n", "1;2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}
