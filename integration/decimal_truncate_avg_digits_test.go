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

// DECIMAL results MySQL computes exactly that came out a unit off in the
// last place (found by a DECIMAL differential fuzzer): TRUNCATE(4.35, 2)
// was 4.34 (math.Trunc of 434.99999999999994), AVG kept the sum's seen
// decimals instead of MySQL's do_div_mod digits for the argument's scale,
// a window SUM of a long literal used its float value, chained + - of
// DECIMALs rounded each float step, sums of 17-digit results were float
// sums, and products past scale 30 were computed in floats (MySQL keeps
// 36 decimals of them for the next operation). Expected strings are MySQL 8.4's.
func TestDecimalTruncateAvgDigits(t *testing.T) {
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
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, q := range []string{
		"CREATE TABLE av (id INT PRIMARY KEY, e DECIMAL(20,5), b DECIMAL(20,6), d DECIMAL(65,30), c DECIMAL(18,9))",
		"INSERT INTO av VALUES (1, 1.5, 23286012.90404, 8695.896935049258991394411771516204, -9), " +
			"(2, 2.25, 0, -0.57559470900547499525255944610, 1.861598190), " +
			"(3, 1.00003, 64696062307986.83, 2.057986096057566703384916362055, 775428967.0)",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows := func(q string) string {
		t.Helper()
		rs, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rs.Close()
		cols, _ := rs.Columns()
		var out []string
		for rs.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rs.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, v.String)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "; ")
	}
	for q, want := range map[string]string{
		"SELECT TRUNCATE(4.35, 2), TRUNCATE(163018.83, 4), TRUNCATE(-163018.83, -2), TRUNCATE(163018.83e0, 4), TRUNCATE(4.35e0, 2)": "4.35 163018.83 -163000 163018.8299 4.34",
		"SELECT AVG(e), AVG(e) * 3, AVG(b), SUM(c), AVG(c) FROM av":                                                                 "1.583343333 4.750029999 21565361864666.5780133333 775428959.861598190 258476319.9538660633333",
		"SELECT id, AVG(b) OVER (ORDER BY id), SUM(12345678.123456789) OVER (ORDER BY id) FROM av ORDER BY id": "1 23286012.9040400000 12345678.123456789; " +
			"2 11643006.4520200000 24691356.246913578; 3 21565361864666.5780133333 37037034.370370367",
		"SELECT (-2.25 + 0.333333333333) - (c * -2.25) FROM av ORDER BY id":                         "-22.166666666667; 2.271929260833; 1744715173.833333333333",
		"SELECT SUM(e + 12345678.123456789), SUM(IFNULL(100000.1, 0) + 12345678.123456789) FROM av": "37037039.120400367 37337034.670370367",
		"SELECT (d * 0.000000000001) * c, d * 12345678.123456789 FROM av ORDER BY id": "-0.000000078263072415443330922550 107356744554.872578722483250637481336221504; " +
			"-0.000000000001071526068458168951 -7106107.006946369067644953931080189047; " +
			"0.001595822032566281721339360817 25407233.924476143209424431816079653383",
		"SELECT CAST(c * d AS DECIMAL(30,12)), c * d FROM av WHERE id = 2": "-1.071526068458 -1.071526068458168951252423257727",
	} {
		if got := rows(q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}
