package catalog

import "context"

// MySQL's OK packet carries an insert id that differs from LAST_INSERT_ID():
// when a statement generates no AUTO_INCREMENT value but writes one
// explicitly (`INSERT INTO t SET id = 5`), the packet holds that value (the
// last one written), which mysqli's insert_id and PDO's lastInsertId()
// return. osTicket's ORM reads it after inserting rows with explicit ids
// and stored 0 as their children's foreign keys.

type explicitInsertIDKey struct{}

// WithExplicitInsertID returns a context in which INSERT records into *id
// the last AUTO_INCREMENT value a row was given explicitly.
func WithExplicitInsertID(ctx context.Context, id *int64) context.Context {
	return context.WithValue(ctx, explicitInsertIDKey{}, id)
}

// noteExplicitInsertID records row's AUTO_INCREMENT column value when the
// row did not generate one (generated == 0).
func noteExplicitInsertID(ctx context.Context, table *TableDef, row []interface{}, generated int64) {
	if ctx == nil || generated != 0 {
		return
	}
	p, _ := ctx.Value(explicitInsertIDKey{}).(*int64)
	if p == nil {
		return
	}
	for i := range table.Columns {
		if !table.Columns[i].AutoIncrement || i >= len(row) {
			continue
		}
		switch v := row[i].(type) {
		case int64:
			if v > 0 {
				*p = v
			}
		case float64:
			if v > 0 && v == float64(int64(v)) {
				*p = int64(v)
			}
		}
		return
	}
}
