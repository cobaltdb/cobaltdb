package engine

import (
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// upsertAutoIncReservation gives INSERT ... VALUES ... ON DUPLICATE KEY
// UPDATE MySQL's AUTO_INCREMENT values. InnoDB reserves one value per
// VALUES row when the statement first generates one; a row that turns
// into an update gives its value back, so the next row takes it, and the
// counter ends past the whole reservation: with 'A' present,
// VALUES ('A'), ('B'), ('A'), ('C') gives B 2 and C 3 and the next INSERT
// 6. Rows used to consume a value each (B 3, C 5). An explicit value
// starts a new reservation at the next generated one. INSERT ... SELECT
// rows give their value back too (the next row takes it, as InnoDB's
// restore_auto_increment does), and the counter ends past InnoDB's bulk
// reservations of 1, 2, 4, ... values covering the rows inserted, plus
// the value a trailing duplicate gave back: two duplicate rows use one
// value, five new rows seven.
type upsertAutoIncReservation struct {
	db    *DB
	table string
	rows  int64 // VALUES rows reserved; 0 for INSERT ... SELECT
	base  int64 // first value generated in the current reservation
	prev  int64
	on    bool
	// INSERT ... SELECT: rows inserted with a generated value, and
	// whether the last row generating one was a duplicate.
	inserted    int64
	trailingDup bool
}

func newUpsertAutoIncReservation(db *DB, stmt *query.InsertStmt, table *catalog.TableDef, rows int) *upsertAutoIncReservation {
	r := &upsertAutoIncReservation{db: db, table: stmt.Table}
	if stmt.Select == nil {
		r.rows = int64(rows)
	}
	for _, c := range table.Columns {
		if c.AutoIncrement {
			r.on = true
			break
		}
	}
	return r
}

func (r *upsertAutoIncReservation) before() {
	if r.on {
		r.prev, _ = r.db.catalog.AutoIncrementCounter(r.table)
	}
}

// after notes one row's insert: inserted, or refused as a duplicate (the
// caller then updates the existing row or fails the statement).
func (r *upsertAutoIncReservation) after(inserted bool, explicit int64) {
	if !r.on {
		return
	}
	now, _ := r.db.catalog.AutoIncrementCounter(r.table)
	if inserted && explicit > 0 {
		r.base, r.inserted, r.trailingDup = 0, 0, false // an explicit value moved the counter
		return
	}
	gen := catalog.NextAutoIncrementAfter(r.prev)
	if inc := catalog.AutoIncrementIncrement(); gen == r.prev || now != gen+inc-1 {
		return // no value generated
	}
	if r.base == 0 {
		r.base = gen
	}
	r.trailingDup = !inserted
	if inserted {
		r.inserted++
	}
	if !inserted {
		r.db.catalog.ReleaseAutoIncrementValue(r.table, gen)
	}
}

// finish raises the counter past the reservation.
func (r *upsertAutoIncReservation) finish() {
	if r.on && r.base > 0 && r.rows > 0 {
		_ = r.db.catalog.SetAutoIncrementStart(r.table, r.base+r.rows*catalog.AutoIncrementIncrement())
	}
	if r.on && r.base > 0 && r.rows == 0 {
		needed := r.inserted
		if r.trailingDup {
			needed++
		}
		var reserved int64
		for batch := int64(1); reserved < needed; batch *= 2 {
			reserved += batch
		}
		end := r.base + reserved*catalog.AutoIncrementIncrement()
		if now, _ := r.db.catalog.AutoIncrementCounter(r.table); end > now+1 {
			_ = r.db.catalog.SetAutoIncrementStart(r.table, end)
		}
	}
}
