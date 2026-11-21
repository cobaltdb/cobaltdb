package engine

import (
	"context"
	"testing"
	"time"
)

// SELECT ... FOR UPDATE over a join locked nothing: only single-table
// queries recorded and locked their rows, so a read-modify-write through a
// join (Django's select_for_update().select_related(), Rails' lock with
// joins) could lose updates. Each joined base table's rows in the result
// are now locked, as in InnoDB; FOR UPDATE OF limits the tables.
func TestRowLockSelectForUpdateJoin(t *testing.T) {
	for _, c := range []struct {
		name        string
		sql         string
		acctLocked  bool
		ownerLocked bool
	}{
		{"inner join", "SELECT a.v, o.name FROM acct a JOIN owner o ON o.id = a.owner_id WHERE a.id = 1 FOR UPDATE", true, true},
		{"left join", "SELECT a.v, o.name FROM acct a LEFT JOIN owner o ON o.id = a.owner_id WHERE a.id = 1 FOR UPDATE", true, true},
		{"of acct", "SELECT a.v, o.name FROM acct a JOIN owner o ON o.id = a.owner_id WHERE a.id = 1 FOR UPDATE OF a", true, false},
		{"of owner", "SELECT a.v, o.name FROM acct a JOIN owner o ON o.id = a.owner_id WHERE a.id = 1 FOR UPDATE OF o", false, true},
		// A job-queue claim locks the first row only.
		{"order by limit", "SELECT a.v, o.name FROM acct a JOIN owner o ON o.id = a.owner_id ORDER BY a.id LIMIT 1 FOR UPDATE", true, true},
		{"aggregate", "SELECT SUM(a.v) FROM acct a WHERE a.id = 1 FOR UPDATE", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openRowLockDB(t)
			ctx := context.Background()
			for _, q := range []string{
				"ALTER TABLE acct ADD COLUMN owner_id INTEGER",
				"CREATE TABLE owner (id INTEGER PRIMARY KEY, name TEXT)",
				"INSERT INTO owner VALUES (10, 'x'), (20, 'y')",
				"UPDATE acct SET owner_id = 10 WHERE id = 1",
				"UPDATE acct SET owner_id = 20 WHERE id = 2",
			} {
				if _, err := db.Exec(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			rows, err := tx.Query(ctx, c.sql)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for rows.Next() {
				n++
			}
			rows.Close()
			if n != 1 {
				t.Fatalf("%d rows, want 1", n)
			}
			var waiting []<-chan error
			for _, w := range []struct {
				sql    string
				locked bool
			}{
				{"UPDATE acct SET v = v + 1 WHERE id = 1", c.acctLocked},
				{"UPDATE owner SET name = 'z' WHERE id = 10", c.ownerLocked},
				{"UPDATE acct SET v = v + 1 WHERE id = 2", false},
				{"UPDATE owner SET name = 'z' WHERE id = 20", false},
			} {
				done := make(chan error, 1)
				go func(sql string) {
					_, err := db.Exec(ctx, sql)
					done <- err
				}(w.sql)
				// A statement that must not wait gets seconds to finish:
				// under -race on a loaded machine 150 ms was too little
				// (it was reported as waiting). One that must wait cannot
				// finish before the transaction ends either way.
				blocked := stillBlocked(done)
				if blocked && !w.locked {
					select {
					case err := <-done:
						blocked = false
						done <- err
					case <-time.After(5 * time.Second):
					}
				}
				if blocked != w.locked {
					t.Errorf("%s waited: %v, want %v", w.sql, blocked, w.locked)
				} else if blocked {
					waiting = append(waiting, done)
				}
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			for _, done := range waiting {
				if err := waitResult(t, done); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// A read-modify-write through a joined FOR UPDATE does not lose updates:
// 8 workers each add 1 ten times to the value they read through the join.
// Without locks the reads overlapped and increments were lost (or failed
// at COMMIT).
func TestRowLockSelectForUpdateJoinNoLostUpdate(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()
	for _, q := range []string{
		"ALTER TABLE acct ADD COLUMN owner_id INTEGER",
		"CREATE TABLE owner (id INTEGER PRIMARY KEY, name TEXT)",
		"INSERT INTO owner VALUES (10, 'x')",
		"UPDATE acct SET owner_id = 10",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	const workers, rounds = 8, 10
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func() {
			for i := 0; i < rounds; i++ {
				err := func() error {
					tx, err := db.Begin(ctx)
					if err != nil {
						return err
					}
					defer func() { _ = tx.Rollback() }()
					rows, err := tx.Query(ctx, "SELECT a.v FROM acct a JOIN owner o ON o.id = a.owner_id WHERE o.name = 'x' AND a.id = 1 FOR UPDATE")
					if err != nil {
						return err
					}
					var v int64
					for rows.Next() {
						if err := rows.Scan(&v); err != nil {
							rows.Close()
							return err
						}
					}
					rows.Close()
					if _, err := tx.Exec(ctx, "UPDATE acct SET v = ? WHERE id = 1", v+1); err != nil {
						return err
					}
					return tx.Commit()
				}()
				if err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	for w := 0; w < workers; w++ {
		if err := waitResult(t, errs); err != nil {
			t.Fatalf("worker: %v", err)
		}
	}
	if v := rowValue(t, db, 1); v != workers*rounds {
		t.Fatalf("v = %d after %d increments: updates were lost", v, workers*rounds)
	}
}
