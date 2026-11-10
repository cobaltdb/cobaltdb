package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Equalities on two or more leading columns of a composite index use the
// whole prefix: `company_id = ? AND number = ?` with UNIQUE (company_id,
// number) read every row of the company through an index on company_id
// (Invoice Ninja checks each new invoice number this way; 57 ms per check
// at 50,000 invoices of one company, now a point read), and `company_id =
// ? AND deleted_at IS NULL` uses (company_id, deleted_at). Results stay
// those of a scan, inside a transaction too.
func TestCompositePrefixLookup(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE inv (id INT PRIMARY KEY, company_id INT NOT NULL, number VARCHAR(50), deleted_at DATETIME NULL, UNIQUE KEY cn (company_id, number), KEY cd (company_id, deleted_at))")
	var sb strings.Builder
	for n := 0; n < 2000; n++ {
		if n > 0 {
			sb.WriteString(",")
		}
		del := "NULL"
		if n%4 != 0 {
			del = "'2024-01-01 00:00:00'"
		}
		fmt.Fprintf(&sb, "(%d, %d, '%05d', %s)", n, n%2+1, n, del)
	}
	mustExec(t, db, ctx, "INSERT INTO inv VALUES "+sb.String())
	scans := func() int64 { return db.StatusVariables()["Select_scan"] }
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM inv WHERE company_id = 2 AND number = '01999'", "1999"},
		{"SELECT id FROM inv WHERE company_id = 1 AND number = '01999'", ""},
		{"SELECT EXISTS(SELECT * FROM inv WHERE company_id = 2 AND number = '00007') AS e", "true"},
		{"SELECT COUNT(*) FROM inv WHERE company_id = 1 AND deleted_at IS NULL", "500"},
		{"SELECT COUNT(*) FROM inv WHERE inv.company_id = 2 AND inv.deleted_at IS NULL", "0"},
	} {
		s0 := scans()
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
		if s := scans() - s0; s != 0 {
			t.Errorf("%s: Select_scan +%d, want an index lookup", c.sql, s)
		}
	}
	// EXPLAIN names the index and the rows it reads: the whole prefix, not
	// the 1,000 rows of the company.
	for _, c := range []struct{ sql, want string }{
		{"EXPLAIN SELECT id FROM inv WHERE company_id = 2 AND number = '01999'", "Index Scan|inv (index: cn)|1"},
		{"EXPLAIN SELECT id FROM inv WHERE company_id = 1 AND deleted_at IS NULL", "Index Scan|inv (index: cd)|500"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		if rows.Next() {
			var id, parent, op, detail, cost, n interface{}
			if err := rows.Scan(&id, &parent, &op, &detail, &cost, &n); err != nil {
				t.Fatal(err)
			}
			got = fmt.Sprintf("%v|%v|%v", op, detail, n)
		}
		rows.Close()
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.sql, got, c.want)
		}
	}
	// The transaction's own rows are found before COMMIT.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO inv VALUES (5000, 1, 'X1', NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE inv SET deleted_at = NULL WHERE company_id = 2 AND number = '00001'"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM inv WHERE company_id = 1 AND number = 'X1'", "5000"},
		{"SELECT COUNT(*) FROM inv WHERE company_id = 2 AND deleted_at IS NULL", "1"},
		{"SELECT COUNT(*) FROM inv WHERE company_id = 1 AND deleted_at IS NULL", "501"},
	} {
		rows, err := tx.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprint(v))
		}
		rows.Close()
		if g := strings.Join(got, ";"); g != c.want {
			t.Errorf("in tx: %s = %q, want %q", c.sql, g, c.want)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE inv"); got != "cobaltdb.inv|check|status|OK" {
		t.Errorf("CHECK TABLE = %s", got)
	}
}
