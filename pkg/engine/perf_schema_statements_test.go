package engine

import (
	"context"
	"testing"
)

func TestPerfSchemaProcesslistAndStatementSummary(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	sess := NewSession()
	sess.SetProcessList(func() [][]interface{} {
		return [][]interface{}{
			{int64(7), "app", "127.0.0.1:50000", "cobaltdb", "Query", int64(2), "executing", "SELECT 1"},
		}
	})
	mctx := WithSession(ctx, sess)

	// 1. performance_schema.processlist mirrors live processlist rows.
	var pid, ptime int64
	var user, host, dbname, cmd, state, info string
	if err := db.QueryRow(mctx,
		`SELECT ID, USER, HOST, DB, COMMAND, TIME, STATE, INFO FROM performance_schema.processlist`,
	).Scan(&pid, &user, &host, &dbname, &cmd, &ptime, &state, &info); err != nil {
		t.Fatalf("query performance_schema.processlist: %v", err)
	}
	if pid != 7 || user != "app" || dbname != "cobaltdb" || cmd != "Query" || ptime != 2 || info != "SELECT 1" {
		t.Fatalf("unexpected processlist row: id=%d user=%q db=%q cmd=%q time=%d info=%q", pid, user, dbname, cmd, ptime, info)
	}

	// 2. Execute DDL/DML/SELECT and verify live statement summary counters.
	if _, err := db.Exec(mctx, `CREATE TABLE ps_items (id INT PRIMARY KEY, name VARCHAR(32))`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(mctx, `INSERT INTO ps_items VALUES (1, 'a'), (2, 'b')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(mctx, `SELECT COUNT(*) FROM ps_items WHERE name = 'a'`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("select count = (%d, %v), want (1, nil)", cnt, err)
	}

	rows, err := db.Query(mctx,
		`SELECT EVENT_NAME, COUNT_STAR, SUM_ROWS_AFFECTED, SUM_SELECT_SCAN FROM performance_schema.events_statements_summary_global_by_event_name`,
	)
	if err != nil {
		t.Fatalf("query events_statements_summary_global_by_event_name: %v", err)
	}
	defer rows.Close()

	type evStats struct {
		count, rowsAff, selScan int64
	}
	got := make(map[string]evStats)
	for rows.Next() {
		var name string
		var st evStats
		if err := rows.Scan(&name, &st.count, &st.rowsAff, &st.selScan); err != nil {
			t.Fatalf("scan event summary row: %v", err)
		}
		got[name] = st
	}
	if got["statement/sql/insert"].rowsAff < 2 {
		t.Fatalf("insert summary = %+v, want SUM_ROWS_AFFECTED >= 2", got["statement/sql/insert"])
	}
	if got["statement/sql/select"].selScan < 1 {
		t.Fatalf("select summary = %+v, want SUM_SELECT_SCAN >= 1", got["statement/sql/select"])
	}
	if _, ok := got["statement/sql/update"]; !ok {
		t.Fatalf("missing statement/sql/update in summary: %+v", got)
	}

	// 3. information_schema.INNODB_TABLES & INNODB_INDEXES expose live tables and indexes.
	if _, err := db.Exec(mctx, `CREATE INDEX idx_ps_name ON ps_items (name)`); err != nil {
		t.Fatalf("create index: %v", err)
	}
	var tblName, rowFmt string
	var nCols int64
	if err := db.QueryRow(mctx,
		`SELECT NAME, N_COLS, ROW_FORMAT FROM information_schema.INNODB_TABLES WHERE NAME LIKE '%ps_items'`,
	).Scan(&tblName, &nCols, &rowFmt); err != nil {
		t.Fatalf("query INNODB_TABLES: %v", err)
	}
	// N_COLS counts InnoDB's three hidden columns, as MySQL 8.4 does.
	if nCols != 5 || rowFmt != "Dynamic" {
		t.Fatalf("INNODB_TABLES row = (%q, %d, %q), want (*ps_items, 5, Dynamic)", tblName, nCols, rowFmt)
	}

	idxRows, err := db.Query(mctx, `SELECT NAME, TYPE FROM information_schema.INNODB_INDEXES`)
	if err != nil {
		t.Fatalf("query INNODB_INDEXES: %v", err)
	}
	defer idxRows.Close()
	idxTypes := make(map[string]int64)
	for idxRows.Next() {
		var iname string
		var itype int64
		if err := idxRows.Scan(&iname, &itype); err != nil {
			t.Fatalf("scan INNODB_INDEXES: %v", err)
		}
		idxTypes[iname] = itype
	}
	if idxTypes["PRIMARY"] != 3 || idxTypes["idx_ps_name"] != 0 {
		t.Fatalf("INNODB_INDEXES = %+v, want PRIMARY=3 and idx_ps_name=0", idxTypes)
	}

	// 4. performance_schema.setup_consumers reports active global/thread instrumentation.
	var enabled string
	if err := db.QueryRow(mctx,
		`SELECT ENABLED FROM performance_schema.setup_consumers WHERE NAME = 'global_instrumentation'`,
	).Scan(&enabled); err != nil || enabled != "YES" {
		t.Fatalf("setup_consumers global_instrumentation = (%q, %v), want (YES, nil)", enabled, err)
	}
}
