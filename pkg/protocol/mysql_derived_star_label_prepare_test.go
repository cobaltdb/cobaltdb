package protocol

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// The COM_STMT_PREPARE response names an unaliased expression beside a
// star over a derived table after its text, as MySQL 8.4.13 and 8.0.46 do
// (#90), next to aliased, duplicate and star columns. It was "expr".
func TestDerivedStarLabelPrepareMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		`CREATE TABLE dsl (id INT, v INT, w INT)`,
		`INSERT INTO dsl VALUES (1,10,3),(2,20,1)`,
	} {
		if _, err := db.Exec(t.Context(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ sql, cols string }{
		{`SELECT x.*, NULL FROM (SELECT v, w FROM dsl) x`, "v,w,NULL"},
		{`SELECT *, v * w FROM (SELECT v, w FROM dsl WHERE v > 99) x`, "v,w,v * w"},
		{`SELECT x.v, NULL, x.*, w - 1 FROM (SELECT v, w FROM dsl) x ORDER BY 4, 1`, "v,NULL,v,w,w - 1"},
		{`SELECT x.*, 'a', 1, CONCAT(v, 'x') FROM (SELECT v, w FROM dsl) x ORDER BY 5 DESC`, "v,w,a,1,CONCAT(v, 'x')"},
		{`SELECT x.*, v + 1 AS p, NULL AS n, v FROM (SELECT v, w FROM dsl) x`, "v,w,p,n,v"},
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
