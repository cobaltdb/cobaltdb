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

// SET time_zone was accepted and ignored (@@time_zone stayed SYSTEM) and
// NOW() read the host's local time while UNIX_TIMESTAMP/FROM_UNIXTIME and
// the reported system_time_zone were UTC. Frameworks set the session zone
// (Laravel sends SET time_zone='+00:00') and expect NOW() and DEFAULT
// CURRENT_TIMESTAMP in it. Expected values are MySQL 8.4's.
func TestSessionTimeZone(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	one := func(q string) string {
		t.Helper()
		var s sql.NullString
		if err := c.QueryRowContext(ctx, q).Scan(&s); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return s.String
	}
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if got := one("SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW())"); got != "0" {
		t.Errorf("NOW() under SYSTEM (UTC) is %s minutes off UTC", got)
	}
	exec("SET time_zone = '+03:00'")
	if got := one("SELECT @@time_zone"); got != "+03:00" {
		t.Errorf("@@time_zone = %s", got)
	}
	if got := one("SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW())"); got != "180" {
		t.Errorf("NOW() at +03:00 is %s minutes off UTC", got)
	}
	if got := one("SELECT CONCAT(UNIX_TIMESTAMP('2024-01-01 12:00:00'), ' ', FROM_UNIXTIME(1704099600))"); got != "1704099600 2024-01-01 12:00:00" {
		t.Errorf("UNIX_TIMESTAMP/FROM_UNIXTIME at +03:00: %s", got)
	}
	exec("CREATE TABLE tzt (id INT PRIMARY KEY, dt DATETIME DEFAULT CURRENT_TIMESTAMP)")
	exec("INSERT INTO tzt (id) VALUES (1)")
	if got := one("SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), dt) BETWEEN 179 AND 181 FROM tzt"); got != "1" {
		t.Errorf("DEFAULT CURRENT_TIMESTAMP at +03:00: %s", got)
	}
	exec("SET time_zone = 'Europe/Istanbul'")
	if got := one("SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW())"); got != "180" {
		t.Errorf("Europe/Istanbul: %s", got)
	}
	for _, bad := range []string{"Mars/Base", "+15:00"} {
		if _, err := c.ExecContext(ctx, "SET time_zone = '"+bad+"'"); err == nil || !strings.Contains(err.Error(), "1298") {
			t.Errorf("SET time_zone = %q: %v", bad, err)
		}
	}
	exec("SET time_zone = 'SYSTEM'")
	if got := one("SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW())"); got != "0" {
		t.Errorf("back to SYSTEM: %s", got)
	}

	// Options.DefaultTimeZone is the zone of SYSTEM.
	opts := engine.DefaultOptions()
	opts.DefaultTimeZone = "-05:30"
	local, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	if got := rowsToStr(t, local, ctx, "SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW()), FROM_UNIXTIME(0)"); got != "-330|1969-12-31 18:30:00" {
		t.Errorf("DefaultTimeZone -05:30: %s", got)
	}
	opts.DefaultTimeZone = "Nowhere/Zone"
	if _, err := engine.Open(":memory:", opts); err == nil {
		t.Error("an unknown default time zone was accepted")
	}
}
