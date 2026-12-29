package engine

import (
	"context"
	"testing"
	"time"
)

// CONVERT_TZ reads 'SYSTEM' as the server's system zone
// (Options.DefaultTimeZone, UTC by default), not the host's local zone,
// and refuses offsets outside MySQL's -13:59 .. +14:00 with NULL.
func TestConvertTZSystemZoneAndOffsetRange(t *testing.T) {
	saved := time.Local
	time.Local = time.FixedZone("host", 2*3600) // a host zone that is not UTC
	defer func() { time.Local = saved }()
	_, check := dfuzzSemanticsDB(t)
	check("SELECT CONVERT_TZ('2024-01-01', 'SYSTEM', '+01:00'), CONVERT_TZ('2024-01-01 00:00:00', '+00:00', '+14:00'), "+
		"CONVERT_TZ('2024-01-01', '+00:00', '+14:01') IS NULL, CONVERT_TZ('2024-01-01', '-14:00', '+00:00') IS NULL, "+
		"CONVERT_TZ('2024-01-01 00:00:00', '-13:59', '+00:00')",
		"2024-01-01 01:00:00,2024-01-01 14:00:00,true,true,2024-01-01 13:59:00")

	opts := DefaultOptions()
	opts.DefaultTimeZone = "+03:00"
	db, err := Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		if reset, err := Open(":memory:", nil); err == nil { // SYSTEM back to UTC for other tests
			_ = reset.Close()
		}
	}()
	rows, err := db.Query(context.Background(), "SELECT CONVERT_TZ('2024-01-01 00:00:00', 'SYSTEM', '+00:00')")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var got string
	if !rows.Next() || rows.Scan(&got) != nil || got != "2023-12-31 21:00:00" {
		t.Errorf("SYSTEM of a +03:00 server: got %q", got)
	}
}
