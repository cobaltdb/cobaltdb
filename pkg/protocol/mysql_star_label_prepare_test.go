package protocol

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// The COM_STMT_PREPARE response names an unaliased expression beside a
// star over a base table, a join, an inlined CTE or a view after its
// text, as MySQL 8.4.13 and 8.0.46 do (#93), next to aliased, duplicate
// and star columns. It was "expr" (or "CONCAT()").
func TestStarLabelPrepareMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		`CREATE TABLE sla (id INT, v INT, w INT)`,
		`INSERT INTO sla VALUES (1,10,3),(2,20,1)`,
		`CREATE TABLE slb (id INT, k VARCHAR(5))`,
		`INSERT INTO slb VALUES (1,'x')`,
		`CREATE TABLE sli (id INT, v INT, h INT INVISIBLE)`,
		`CREATE VIEW slv AS SELECT id, v, w FROM sla`,
	} {
		if _, err := db.Exec(t.Context(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	cases := []struct{ sql, cols string }{
		{`SELECT t.*, NULL, v + 1 FROM sla t`, "id,v,w,NULL,v + 1"},
		{`SELECT NULL, sla.*, 'a', 1 FROM sla WHERE id > 99`, "NULL,id,v,w,a,1"},
		{`SELECT t.*, CONCAT(v, 'x') FROM sla t`, "id,v,w,CONCAT(v, 'x')"},
		{`SELECT a.*, b.*, NULL, a.v + 1 FROM sla a JOIN slb b ON a.id = b.id`, "id,v,w,id,k,NULL,a.v + 1"},
		{`SELECT *, NULL FROM sla a JOIN slb b USING (id)`, "id,v,w,k,NULL"},
		{`WITH c AS (SELECT v, w FROM sla) SELECT *, v + 1 FROM c`, "v,w,v + 1"},
		{`SELECT slv.*, NULL FROM slv`, "id,v,w,NULL"},
		{`SELECT *, v + 1 FROM sli`, "id,v,v + 1"},
		{`SELECT t.*, v + 1 AS p, NULL AS n, v FROM sla t`, "id,v,w,p,n,v"},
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
