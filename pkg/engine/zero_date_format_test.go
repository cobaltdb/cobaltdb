package engine

import "testing"

// DATE_FORMAT of dates with zero parts follows MySQL 8.4's make_date_time
// and calc_week, unsigned arithmetic included.
func TestDateFormatOfZeroParts(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "SET sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT DATE_FORMAT(0, '%j %U %u %V %v %X %x %D')", "000 613566757 613566757 613566757 01 0000 0001 0th"},
		{"SELECT DATE_FORMAT('0000-01-00', '%j|%U|%u|%V|%v|%X|%x|%a|%w|%M')", "000|52|00|52|52|4294967295|4294967295|Sat|6|January"},
		{"SELECT DATE_FORMAT('0000-05-00', '%j|%U|%u|%V|%v|%X|%W')", "120|18|17|18|17|0000|Sunday"},
		{"SELECT DATE_FORMAT('1999-01-00', '%U|%u|%V|%v|%X|%x|%a')", "00|00|52|53|1998|1998|Thu"},
		{"SELECT DATE_FORMAT('2000-00-15', '%D')", "15th"},
		{"SELECT DATE_FORMAT('2000-00-15', '%M')", "<nil>"},
		{"SELECT DATE_FORMAT(0, '%a')", "<nil>"},
		{"SELECT DATE_FORMAT(0.1, '%f'), DATE_FORMAT(20240101.25, '%f')", "100000,000000"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
}
