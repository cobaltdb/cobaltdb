package catalog

import (
	"errors"
	"math"
	"sync/atomic"
)

// cappedAutoIncrement returns the value an AUTO_INCREMENT primary key
// takes when the table's counter has passed the largest value its declared
// type holds (TINYINT 127, TINYINT UNSIGNED 255, SMALLINT, MEDIUMINT): that
// largest value, as in MySQL, so the insert fails as a duplicate key (1062)
// once a row holds it. The generated value was used as the row's key
// while the column stored it clamped (non-strict) or refused it (1264,
// strict), so a non-strict INSERT stored a second row with the same
// primary key value under another key. Keyless tables' row ids and
// composite keys are not capped.
func cappedAutoIncrement(table *TableDef, v int64) int64 {
	if len(table.PrimaryKey) != 1 {
		return v
	}
	idx := table.GetColumnIndex(table.PrimaryKey[0])
	if idx < 0 || table.Columns[idx].SQLType == "" {
		return v
	}
	if l := declaredLimitsFor(table.Columns[idx].SQLType); l.hasRange && v > l.maxInt {
		return l.maxInt
	}
	return v
}

// storedRowIsLive reports whether stored row bytes hold a live row (not a
// delete tombstone).
func storedRowIsLive(data []byte, ncols int) bool {
	_, live, err := decodeLiveRow(data, ncols)
	return err == nil && live
}

// ErrAutoIncrementExhausted is MySQL's 1467: a BIGINT UNSIGNED
// AUTO_INCREMENT counter has no next value.
var ErrAutoIncrementExhausted = errors.New("Failed to read auto-increment value from storage engine") //nolint:staticcheck // MySQL's message (1467)

// nextAutoIncrement takes the table's next AUTO_INCREMENT value. The
// counter is an int64: once it holds the largest one (a BIGINT key at
// 9223372036854775807, or a BIGINT UNSIGNED key past it, see
// raiseUnsignedAutoIncrement) it stays there. A signed key then takes that
// value again, so the insert fails as a duplicate (1062) as in MySQL; an
// unsigned one fails with 1467 (MySQL numbers on up to 2^64-2 and fails
// there; this counter cannot hold those values). Incrementing past it
// wrapped the counter to negative numbers, and the value went through
// a float64 that refused 2^63-1 itself as out of range.
func nextAutoIncrement(table *TableDef) (int64, error) {
	inc, off := autoIncrementStep()
	for {
		cur := atomic.LoadInt64(&table.AutoIncSeq)
		if cur == math.MaxInt64 {
			if autoIncrementUnsignedBigint(table) {
				return 0, ErrAutoIncrementExhausted
			}
			return cur, nil
		}
		next := autoIncrementAfter(cur, inc, off)
		// The counter holds the next value less one, as InnoDB stores the
		// next value: v + increment after a generated v (so a session
		// with another increment continues from there).
		if atomic.CompareAndSwapInt64(&table.AutoIncSeq, cur, autoIncrementCounterAfter(next, inc)) {
			return next, nil
		}
	}
}

// autoIncrementStep is the bound session's auto_increment_increment and
// auto_increment_offset (1 and 1 unbound). An offset past the increment
// is ignored, as InnoDB ignores it: the values are then multiples of the
// increment.
func autoIncrementStep() (inc, off int64) {
	f := boundSQLModeFlags()
	inc, off = f.AutoIncrementIncrement, f.AutoIncrementOffset
	if inc < 1 {
		inc = 1
	}
	if off < 1 {
		off = 1
	}
	if off > inc {
		off = 0 // InnoDB's innobase_next_autoinc: multiples of the increment
	}
	return inc, off
}

// autoIncrementAfter is the first value of the series off, off + inc,
// off + 2*inc, ... past cur (MySQL's compute_next_insert_id), the largest
// int64 when the series passes it.
func autoIncrementAfter(cur, inc, off int64) int64 {
	if inc == 1 {
		if cur == math.MaxInt64 {
			return cur
		}
		return cur + 1
	}
	if cur < off {
		return off
	}
	k := (cur-off)/inc + 1
	if k > (math.MaxInt64-off)/inc {
		return math.MaxInt64
	}
	return off + k*inc
}

// autoIncrementCounterAfter is the counter after the value v was
// generated or written: the next value less one, v + inc - 1.
func autoIncrementCounterAfter(v, inc int64) int64 {
	if inc <= 1 || v > math.MaxInt64-inc {
		return v
	}
	return v + inc - 1
}

// autoIncrementRaiseTarget is the counter an explicit value v raises it
// to: the next series value after v less one (InnoDB's
// innobase_next_autoinc), v itself with increment 1.
func autoIncrementRaiseTarget(v int64) int64 {
	inc, off := autoIncrementStep()
	if inc == 1 {
		return v
	}
	return autoIncrementAfter(v, inc, off) - 1
}

// AutoIncrementIncrement is the statement's auto_increment_increment.
func AutoIncrementIncrement() int64 {
	inc, _ := autoIncrementStep()
	return inc
}

// NextAutoIncrementAfter is the value a generated AUTO_INCREMENT takes
// after counter cur under the statement's auto_increment_increment and
// auto_increment_offset.
func NextAutoIncrementAfter(cur int64) int64 {
	inc, off := autoIncrementStep()
	return autoIncrementAfter(cur, inc, off)
}

// autoIncrementUnsignedBigint reports whether the table's AUTO_INCREMENT
// column is a BIGINT UNSIGNED.
func autoIncrementUnsignedBigint(table *TableDef) bool {
	for i := range table.Columns {
		if table.Columns[i].AutoIncrement {
			return unsignedBigintType(table.Columns[i].SQLType)
		}
	}
	return false
}

// raiseUnsignedAutoIncrement moves the counter to its largest value when
// row writes a BIGINT UNSIGNED AUTO_INCREMENT value past the int64 range:
// the counter used to stay behind and generated 1, 2, ... after it.
func raiseUnsignedAutoIncrement(table *TableDef, row []interface{}) {
	for i := range table.Columns {
		if !table.Columns[i].AutoIncrement || i >= len(row) {
			continue
		}
		if u, ok := row[i].(uint64); ok && u > math.MaxInt64 {
			atomic.StoreInt64(&table.AutoIncSeq, math.MaxInt64)
		}
		return
	}
}

// autoIncrementCell is the row value of a generated AUTO_INCREMENT
// value v: an int64 for an integer column (a float64 lost the low bits of
// values past 2^53, and 2^63-1 rounded to 2^63, out of range), a float64
// for a FLOAT/DOUBLE one.
func autoIncrementCell(col *ColumnDef, v int64) interface{} {
	if col.Type == "INTEGER" && v != 0 {
		return v
	}
	return float64(v)
}
