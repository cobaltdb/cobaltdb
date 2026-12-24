package engine

import "testing"

// TIME texts of days and hours, and texts past TIME's range, read as
// MySQL 8.4's str_to_time does; column writes still refuse junk.
func TestTimeDaysHoursText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT TIME('1 10'), TIME('2 3 4'), TIME('1 2'), TIME('35 0'), TIME('0 900'), TIME_TO_SEC('900:00:00'), " +
		"ADDTIME('900:00:00', '-100:00:00'), TIME('-1 10'), TIME('1 23.5')"
	if got, want := queryRowsText(t, db, ctx, q), "34:00:00,51:00:00,00:00:01,00:00:35,838:59:59,3020399,738:59:59,-34:00:00,47:00:00.5"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE tdh (t TIME)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO tdh VALUES ('1 10')"); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"'2 3 4'", "'1 2'", "'0 900'"} {
		if _, err := db.Exec(ctx, "INSERT INTO tdh VALUES ("+v+")"); err == nil {
			t.Errorf("INSERT %s: want 1292", v)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT t FROM tdh"), "34:00:00"; got != want {
		t.Errorf("stored: got %q, want %q", got, want)
	}
}
