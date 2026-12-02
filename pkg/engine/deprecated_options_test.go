package engine

import (
	"testing"
	"time"
)

// A deprecated flat field set on DefaultOptions() must take effect: the
// nested field then holds its default, not zero, and used to win.
func TestDeprecatedFieldsOverDefaultOptions(t *testing.T) {
	opts := DefaultOptions()
	opts.CacheSize = 512
	opts.PageSize = opts.CoreStorage.PageSize
	opts.WALEnabled = BoolPtr(false)
	opts.MaxConnections = 7
	opts.ConnectionTimeout = 3 * time.Second
	opts.QueryTimeout = 9 * time.Second
	opts.MaxStmtCacheSize = 11
	n := normalizeOptions(opts)
	if n.CoreStorage.CacheSize != 512 {
		t.Errorf("CacheSize = %d, want 512", n.CoreStorage.CacheSize)
	}
	if n.CoreStorage.WALEnabled == nil || *n.CoreStorage.WALEnabled {
		t.Errorf("WALEnabled = %v, want false", n.CoreStorage.WALEnabled)
	}
	if n.ConnectionPool.MaxConnections != 7 || n.ConnectionPool.ConnectionTimeout != 3*time.Second || n.ConnectionPool.QueryTimeout != 9*time.Second {
		t.Errorf("connection pool = %+v", n.ConnectionPool)
	}
	if n.Security.MaxStmtCacheSize != 11 {
		t.Errorf("MaxStmtCacheSize = %d, want 11", n.Security.MaxStmtCacheSize)
	}
}

// A nested field set to something other than its default still wins over
// a flat one, as before.
func TestNestedFieldsWinOverDeprecated(t *testing.T) {
	opts := &Options{CoreStorage: CoreStorage{CacheSize: 64}, CacheSize: 512}
	if n := normalizeOptions(opts); n.CoreStorage.CacheSize != 64 {
		t.Errorf("CacheSize = %d, want 64", n.CoreStorage.CacheSize)
	}
	opts = &Options{CacheSize: 512}
	if n := normalizeOptions(opts); n.CoreStorage.CacheSize != 512 {
		t.Errorf("CacheSize = %d, want 512", n.CoreStorage.CacheSize)
	}
}
