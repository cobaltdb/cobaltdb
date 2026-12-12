package protocol

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// The COM_STMT_PREPARE response names an unaliased window expression
// beside a star after its text, as MySQL 8.4.13 and 8.0.46 do (#94; fixed
// by #93's result slots): it was ROW_NUMBER, COUNT, SUM, ... Populated and
// empty inputs, qualified and bare stars, aliases and a star-free control.
func TestStarWindowLabelPrepareMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		`CREATE TABLE dwa (id INT, v INT, w INT)`,
		`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
		`CREATE TABLE dwe (id INT, v INT, w INT)`,
		`CREATE VIEW dwv AS SELECT v, w FROM dwa ORDER BY v LIMIT 10`,
		`CREATE VIEW dwg AS SELECT w, COUNT(*) AS n FROM dwa GROUP BY w`,
	} {
		if _, err := db.Exec(t.Context(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ sql, cols string }{
		{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w),COUNT(*) OVER ()"},
		{`SELECT *, ROW_NUMBER() OVER (ORDER BY w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER() OVER (ORDER BY w),COUNT(*) OVER ()"},
		{`SELECT ROW_NUMBER() OVER (ORDER BY w), x.* FROM (SELECT v, w FROM dwa) x`, "ROW_NUMBER() OVER (ORDER BY w),v,w"},
		{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) AS rn, COUNT(*) OVER () c FROM (SELECT v, w FROM dwa) x`, "v,w,rn,c"},
		{`SELECT v, ROW_NUMBER() OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x`, "v,ROW_NUMBER() OVER (ORDER BY x.w),COUNT(*) OVER ()"},
		{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwe) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w),COUNT(*) OVER ()"},
		{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) + 1, v + 1 FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w) + 1,v + 1"},
		{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) FROM (SELECT v, w FROM dwa) x ORDER BY 3 DESC`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w)"},
		{`SELECT t.*, ROW_NUMBER() OVER (ORDER BY t.w) FROM dwa t`, "id,v,w,ROW_NUMBER() OVER (ORDER BY t.w)"},
		{`WITH c AS (SELECT v, w FROM dwa) SELECT *, ROW_NUMBER() OVER (ORDER BY w) FROM c`, "v,w,ROW_NUMBER() OVER (ORDER BY w)"},
		{`SELECT x.*, COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x WHERE 1 = 0`, "v,w,COUNT(*) OVER ()"},
		{`SELECT x.*, row_number() over (order by x.w) FROM (SELECT v, w FROM dwa) x`, "v,w,row_number() over (order by x.w)"},
		{`SELECT x.*, ROW_NUMBER()   OVER   (ORDER BY x.w) FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER()   OVER   (ORDER BY x.w)"},
		{`SELECT x.*, FIRST_VALUE(v) OVER (w1 ROWS UNBOUNDED PRECEDING) FROM (SELECT v, w FROM dwa) x WINDOW w1 AS (ORDER BY w)`, "v,w,FIRST_VALUE(v) OVER (w1 ROWS UNBOUNDED PRECEDING)"},
		{`SELECT dwv.*, ROW_NUMBER() OVER (ORDER BY w) FROM dwv`, "v,w,ROW_NUMBER() OVER (ORDER BY w)"},
		{`SELECT g.*, SUM(n) OVER (ORDER BY w), NTILE(2) OVER (ORDER BY w) FROM dwg g`, "w,n,SUM(n) OVER (ORDER BY w),NTILE(2) OVER (ORDER BY w)"},
		{`SELECT x.*, DENSE_RANK() OVER (ORDER BY x.w DESC), PERCENT_RANK() OVER (ORDER BY x.w), CUME_DIST() OVER (ORDER BY x.w) FROM (SELECT DISTINCT v, w FROM dwa) x`, "v,w,DENSE_RANK() OVER (ORDER BY x.w DESC),PERCENT_RANK() OVER (ORDER BY x.w),CUME_DIST() OVER (ORDER BY x.w)"},
		{`SELECT x.*, AVG(v) OVER (PARTITION BY w % 2 ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (SELECT v, w FROM dwa UNION ALL SELECT 1, 2) x`, "v,w,AVG(v) OVER (PARTITION BY w % 2 ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"},
		{`SELECT x.*, LEAD(v) OVER (ORDER BY w), NTH_VALUE(v, 2) OVER (ORDER BY w) FROM (SELECT v, w FROM dwa) AS x WHERE w > 1 ORDER BY w`, "v,w,LEAD(v) OVER (ORDER BY w),NTH_VALUE(v, 2) OVER (ORDER BY w)"},
		{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) FROM (SELECT v, w FROM dwa LIMIT 0) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w)"},
		{`SELECT x.*, MAX(v) OVER () FROM (SELECT v, w FROM dwa) x GROUP BY v, w`, "v,w,MAX(v) OVER ()"},
	}
	for _, tc := range cases {
		client, conn := newTestClient(db)
		if err := client.handleStmtPrepare(tc.sql); err != nil {
			t.Fatalf("prepare %s: %v", tc.sql, err)
		}
		packets := readWrittenPacketsForTest(t, conn.writeBuf.Bytes())
		if len(packets) == 0 || packets[0][0] != 0x00 || len(packets[0]) < 9 {
			t.Errorf("prepare %s: no prepare OK packet (%q)", tc.sql, conn.writeBuf.String())
			continue
		}
		n := int(binary.LittleEndian.Uint16(packets[0][5:]))
		if len(packets) < 1+n {
			t.Errorf("prepare %s: %d packets for %d columns", tc.sql, len(packets), n)
			continue
		}
		names := make([]string, n)
		for i := range names {
			names[i] = parseColumnDefinitionForTest(t, packets[1+i]).name
		}
		if got := strings.Join(names, ","); got != tc.cols {
			t.Errorf("prepare %s: columns %s, want %s", tc.sql, got, tc.cols)
		}
	}
}
