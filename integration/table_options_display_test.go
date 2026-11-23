package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL echoes table options storage does not use (MAX_ROWS, PACK_KEYS,
// KEY_BLOCK_SIZE, STATS_*, CHECKSUM, DELAY_KEY_WRITE, COMPRESSION) in
// SHOW CREATE TABLE and information_schema.TABLES.CREATE_OPTIONS, each in
// its own order, and ALTER TABLE changes them; only ROW_FORMAT was kept,
// and only by CREATE TABLE (ALTER TABLE ... ROW_FORMAT=DYNAMIC was lost).
// Expected text from MySQL 8.4.
func TestTableOptionsDisplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "opts.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	options := func(db *engine.DB) (string, string) {
		show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE rf")
		show = show[strings.Index(show, ") ENGINE")+2:]
		return show, rowsToStr(t, db, ctx, "SELECT ROW_FORMAT, CREATE_OPTIONS FROM information_schema.TABLES WHERE TABLE_NAME = 'rf'")
	}
	mustExec(t, db, ctx, "CREATE TABLE rf (a INT) COMPRESSION='zlib' DELAY_KEY_WRITE=1 STATS_SAMPLE_PAGES=10 STATS_AUTO_RECALC=1 MIN_ROWS=5 ROW_FORMAT=dynamic STATS_PERSISTENT=DEFAULT PACK_KEYS=DEFAULT CHECKSUM=0 MAX_ROWS=0 AVG_ROW_LENGTH=7 COMMENT='c'")
	wantShow := " MIN_ROWS=5 AVG_ROW_LENGTH=7 STATS_AUTO_RECALC=1 STATS_SAMPLE_PAGES=10 DELAY_KEY_WRITE=1 ROW_FORMAT=DYNAMIC COMPRESSION='zlib' COMMENT='c'"
	wantInfo := `Dynamic|min_rows=5 avg_row_length=7 row_format=DYNAMIC stats_sample_pages=10 stats_auto_recalc=1 COMPRESSION="zlib" delay_key_write=1`
	if show, info := options(db); !strings.HasSuffix(show, wantShow) || info != wantInfo {
		t.Errorf("CREATE TABLE:\n got  %s\n      %s\n want %s\n      %s", show, info, wantShow, wantInfo)
	}

	// An ALTER rolled back in a transaction keeps the old options.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE rf ROW_FORMAT=COMPACT, MAX_ROWS=1"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if show, _ := options(db); !strings.HasSuffix(show, wantShow) {
		t.Errorf("after rollback: %s", show)
	}

	mustExec(t, db, ctx, "ALTER TABLE rf ROW_FORMAT=COMPACT, MAX_ROWS=9, STATS_PERSISTENT=1, PACK_KEYS=0")
	mustExec(t, db, ctx, "ALTER TABLE rf ROW_FORMAT=DEFAULT, COMPRESSION='None', MIN_ROWS=0")
	wantShow = " MAX_ROWS=9 AVG_ROW_LENGTH=7 PACK_KEYS=0 STATS_PERSISTENT=1 STATS_AUTO_RECALC=1 STATS_SAMPLE_PAGES=10 DELAY_KEY_WRITE=1 COMPRESSION='None' COMMENT='c'"
	wantInfo = `Dynamic|max_rows=9 avg_row_length=7 stats_sample_pages=10 stats_auto_recalc=1 COMPRESSION="None" stats_persistent=1 pack_keys=0 delay_key_write=1`
	if show, info := options(db); !strings.HasSuffix(show, wantShow) || info != wantInfo {
		t.Errorf("ALTER TABLE:\n got  %s\n      %s\n want %s\n      %s", show, info, wantShow, wantInfo)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if show, info := options(db); !strings.HasSuffix(show, wantShow) || info != wantInfo {
		t.Errorf("after reopen:\n got  %s\n      %s", show, info)
	}
}
