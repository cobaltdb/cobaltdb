package catalog

import (
	"fmt"
	"strings"
	"sync"
)

// copiedZeroDateError is MySQL's 1292 for a zero date (or, under
// NO_ZERO_IN_DATE, a date with a zero month or day) that a strict ALTER
// TABLE copying the table finds in columns [from, to) of a row other than
// skip: MySQL's copy stores every value again, so the session's
// NO_ZERO_DATE refuses dates an earlier session stored (MODIFY a BIGINT of
// a table holding '0000-00-00' in another column fails, row by row and
// column by column); without strict mode it is kept with warning 1264, and
// a zero month or day becomes the zero date (zeroed lists the columns;
// zeroDates applies it).
// Only bound sessions are checked.
func copiedZeroDateError(table *TableDef, values []interface{}, from, to, skip, rowNum int) (zeroed []int, err error) {
	m, bound := zeroDateModes.Load(goroutineID())
	if !bound {
		return nil, nil
	}
	mode := m.(zeroDateMode)
	if !mode.noZeroDate && !mode.noZeroInDate {
		return nil, nil
	}
	lenient, _ := lenientWrite()
	for j := from; j < to && j < len(values) && j < len(table.Columns); j++ {
		col := &table.Columns[j]
		if j == skip || col.SQLType == "" || values[j] == nil || alterConvertsColumn(col.Name) {
			continue
		}
		kind := declaredLimitsFor(col.SQLType).temporal
		if kind == temporalNone {
			continue
		}
		s, ok := toString(values[j])
		if !ok || len(s) < 10 {
			continue
		}
		zero := strings.HasPrefix(s, "0000-00-00") && strings.Trim(s[10:], " 0:.") == ""
		zeroPart := !zero && (s[5:7] == "00" || s[8:10] == "00")
		if (zero && mode.noZeroDate) || (zeroPart && mode.noZeroInDate) {
			if lenient {
				// Kept, with MySQL's warning.
				noteWarning(fmt.Errorf("Out of range value for column '%s' at row %d", col.Name, rowNum)) //nolint:staticcheck // MySQL's message (1264)
				if zeroPart {
					zeroed = append(zeroed, j) // '2024-00-05' becomes the zero date
				}
				continue
			}
			name := "datetime"
			if kind == temporalDate {
				name = "date"
			}
			return nil, fmt.Errorf("Incorrect %s value: '%s' for column '%s' at row %d", name, s, col.Name, rowNum) //nolint:staticcheck // MySQL's message (1292)
		}
	}
	return zeroed, nil
}

// zeroDates writes the zero date over values[j] for each j in cols.
func zeroDates(values []interface{}, cols []int) {
	for _, j := range cols {
		if s, ok := toString(values[j]); ok {
			values[j] = strings.Map(func(r rune) rune {
				if r >= '0' && r <= '9' {
					return '0'
				}
				return r
			}, s)
		}
	}
}

// temporalColumnPositions lists the DATE, DATETIME and TIMESTAMP columns
// of table but skip.
func temporalColumnPositions(table *TableDef, skip int) []int {
	var out []int
	for j := range table.Columns {
		if j != skip && table.Columns[j].SQLType != "" && declaredLimitsFor(table.Columns[j].SQLType).temporal != temporalNone {
			out = append(out, j)
		}
	}
	return out
}

// MySQL's copy converts every column a statement's MODIFY or CHANGE
// actions name at once, so the zero dates of those columns are checked by
// their own conversion only (ALTER TABLE t MODIFY a TIME, MODIFY b TIME
// keeps b's '0000-00-00' as 00:00:00); the actions run one by one here.
var alterConvertedColumns sync.Map // goroutine ID -> map[string]bool

// BindAlterConvertedColumns names the columns the goroutine's ALTER TABLE
// converts (old and new names, any case); the returned function unbinds
// them.
func BindAlterConvertedColumns(names []string) func() {
	if len(names) == 0 {
		return func() {}
	}
	set := make(map[string]bool, len(names))
	for _, n := range names {
		set[strings.ToLower(n)] = true
	}
	id := goroutineID()
	alterConvertedColumns.Store(id, set)
	return func() { alterConvertedColumns.Delete(id) }
}

// alterConvertsColumn reports a column the bound ALTER TABLE converts.
func alterConvertsColumn(name string) bool {
	v, ok := alterConvertedColumns.Load(goroutineID())
	return ok && v.(map[string]bool)[strings.ToLower(name)]
}
