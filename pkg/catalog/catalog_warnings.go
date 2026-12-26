package catalog

import (
	"fmt"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Statement warnings (MySQL's diagnostics area): what a statement did in
// place of failing - a division by zero that read NULL, a value a
// non-strict write stored as the nearest one, a row INSERT IGNORE
// skipped, DROP ... IF EXISTS of a missing object - is recorded as a
// condition on the statement's goroutine. The engine binds a collector per
// statement (BindWarnings) and keeps the conditions for SHOW WARNINGS,
// @@warning_count and the protocol's warning counts. Without a collector
// nothing is recorded.

// Condition is one recorded warning or note; Err carries the text and
// lets the protocol map it to a MySQL code like an error.
type Condition struct {
	Level string // "Warning" or "Note"
	Err   error
}

// maxConditions is MySQL's max_error_count default: later conditions are
// counted but not kept.
const maxConditions = 1024

type warningSink struct {
	mu    sync.Mutex
	conds []Condition
	count int
	// row is the 1-based row of a multi-row INSERT being written (0:
	// none), offset the rows a LOAD DATA wrote in earlier batches: MySQL
	// names the row in a warning ("... at row 3"); every one said row 1.
	row, offset int
	// consts holds the numbers constant strings compared with numbers
	// were converted to (ConstantComparand), so each warns once.
	consts map[query.Expression]interface{}
}

func (s *warningSink) add(level string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row > 0 && err != nil && rowNamedCondition(err.Error()) {
		err = fmt.Errorf("%w at row %d", err, s.offset+s.row)
	}
	s.count++
	if len(s.conds) < maxConditions {
		s.conds = append(s.conds, Condition{Level: level, Err: err})
	}
}

var warningSinks sync.Map // goroutine id -> *warningSink

// BindWarnings starts collecting the calling goroutine's conditions. The
// returned collect function reports them with their total count (kept
// ones are capped at maxConditions); release restores the outer binding.
func BindWarnings() (collect func() ([]Condition, int), release func()) {
	gid := goroutineID()
	prev, had := warningSinks.Load(gid)
	sink := &warningSink{}
	warningSinks.Store(gid, sink)
	collect = func() ([]Condition, int) {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return append([]Condition(nil), sink.conds...), sink.count
	}
	release = func() {
		if had {
			warningSinks.Store(gid, prev)
			return
		}
		warningSinks.Delete(gid)
	}
	return collect, release
}

// noteWarning records a warning for the calling goroutine's statement.
func noteWarning(err error) {
	if v, ok := warningSinks.Load(goroutineID()); ok {
		v.(*warningSink).add("Warning", err)
	}
}

// noteNote records a note (DROP ... IF EXISTS of a missing object).
func noteNote(err error) {
	if v, ok := warningSinks.Load(goroutineID()); ok {
		v.(*warningSink).add("Note", err)
	}
}

// NoteWarning and NoteNote record conditions found outside the catalog
// (the engine's DDL paths).
func NoteWarning(err error) { noteWarning(err) }

// NoteNote: see NoteWarning.
func NoteNote(err error) { noteNote(err) }

// lendWarnings returns a function binding the caller's collector to a
// parallel worker goroutine (and returning its release).
func lendWarnings() func() func() {
	v, ok := warningSinks.Load(goroutineID())
	return func() func() {
		if !ok {
			return func() {}
		}
		gid := goroutineID()
		if _, has := warningSinks.LoadOrStore(gid, v); has {
			return func() {}
		}
		return func() { warningSinks.Delete(gid) }
	}
}

// errTruncatedValue is MySQL's 1292 for a string read as a number.
func errTruncatedValue(kind, s string) error {
	return fmt.Errorf("Truncated incorrect %s value: '%s'", kind, s) //nolint:staticcheck // MySQL's message (1292)
}

// ResetWarnings drops the conditions recorded so far on the calling
// goroutine (a statement about to run again after a lock wait or a
// conflict).
func ResetWarnings() {
	if v, ok := warningSinks.Load(goroutineID()); ok {
		s := v.(*warningSink)
		s.mu.Lock()
		s.conds, s.count, s.consts = nil, 0, nil
		s.mu.Unlock()
	}
}

// warningMark is the number of conditions recorded so far on the calling
// goroutine, for rewriteWarningsSince.
func warningMark() int {
	if v, ok := warningSinks.Load(goroutineID()); ok {
		s := v.(*warningSink)
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.count
	}
	return 0
}

// rewriteWarningsSince passes each condition recorded after mark through
// fn, which returns its replacement or false to drop it.
func rewriteWarningsSince(mark int, fn func(Condition) (Condition, bool)) {
	v, ok := warningSinks.Load(goroutineID())
	if !ok {
		return
	}
	s := v.(*warningSink)
	s.mu.Lock()
	defer s.mu.Unlock()
	if mark >= len(s.conds) {
		return
	}
	kept := s.conds[:mark]
	for _, c := range s.conds[mark:] {
		if r, keep := fn(c); keep {
			kept = append(kept, r)
		} else {
			s.count--
		}
	}
	s.conds = kept
}

// setWarningRow sets the INSERT row warnings name (0 after the rows).
func setWarningRow(n int) {
	if v, ok := warningSinks.Load(goroutineID()); ok {
		sink := v.(*warningSink)
		sink.mu.Lock()
		sink.row = n
		sink.mu.Unlock()
	}
}

// SetWarningRowOffset makes the statement's warnings count rows from n+1
// on (LOAD DATA inserts its rows in batches).
func SetWarningRowOffset(n int) {
	if v, ok := warningSinks.Load(goroutineID()); ok {
		sink := v.(*warningSink)
		sink.mu.Lock()
		sink.offset = n
		sink.mu.Unlock()
	}
}

// warningRowNumber is the row a statement is writing as its conditions
// number it (1 outside a multi-row write).
func warningRowNumber() int {
	v, ok := warningSinks.Load(goroutineID())
	if !ok {
		return 1
	}
	sink := v.(*warningSink)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.row == 0 {
		return sink.offset + 1
	}
	return sink.offset + sink.row
}

// rowSuffix is " at row n" for the row a multi-row INSERT is writing,
// or "" outside one: a strict conversion error names its row too.
func rowSuffix() string {
	v, ok := warningSinks.Load(goroutineID())
	if !ok {
		return ""
	}
	sink := v.(*warningSink)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.row <= 1 && sink.offset == 0 {
		return "" // row 1: the message's default
	}
	if sink.row == 0 {
		return ""
	}
	return fmt.Sprintf(" at row %d", sink.offset+sink.row)
}

// rowNamedCondition reports a condition MySQL words with its row: value
// conversions (1264, 1265, 1292, 1366, 1406), not 1048 or 1062.
func rowNamedCondition(msg string) bool {
	if strings.Contains(msg, " at row ") {
		return false
	}
	m := strings.ToLower(msg)
	for _, k := range []string{"out of range", "invalid integer value", "invalid real value", "invalid decimal value",
		"incorrect date", "incorrect time", "incorrect datetime", "data truncated", "data too long", "too long"} {
		if strings.Contains(m, k) {
			return true
		}
	}
	return false
}

// ConstantComparand implements query.ConstantComparandEvaluator: a
// string literal or parameter that is not wholly a number, compared with
// a number, is converted once per statement and warns once, as MySQL
// converts the constant before reading rows (WHERE i < 'b' warned per
// row). The warning says DECIMAL when the number is a DECIMAL-typed
// expression that is no constant, else DOUBLE, as MySQL's.
func (ctx *EvalContext) ConstantComparand(e query.Expression, s string, numExpr query.Expression) (interface{}, bool) {
	t := strings.TrimLeft(s, " \t\n\r")
	prefix := numericPrefixRe.FindString(t)
	if strings.TrimRight(t[len(prefix):], " \t\n\r") == "" {
		return nil, false // a number: compared as before (exact integers)
	}
	v, ok := warningSinks.Load(goroutineID())
	if !ok {
		return nil, false
	}
	sink := v.(*warningSink)
	sink.mu.Lock()
	n, seen := sink.consts[e]
	sink.mu.Unlock()
	if seen {
		return n, true
	}
	kind := "DOUBLE"
	if _, dec := query.DecimalScale(numExpr, ctx); dec && !constantExpr(numExpr) {
		kind = "DECIMAL"
	}
	n = numericOperand(s, false)
	noteConversion(errTruncatedValue(kind, s))
	sink.mu.Lock()
	if sink.consts == nil {
		sink.consts = map[query.Expression]interface{}{}
	}
	sink.consts[e] = n
	sink.mu.Unlock()
	return n, true
}

// constantExpr reports an expression of literals only.
func constantExpr(e query.Expression) bool {
	switch x := e.(type) {
	case *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral, *query.NullLiteral, *query.PlaceholderExpr:
		return true
	case *query.UnaryExpr:
		return constantExpr(x.Expr)
	case *query.BinaryExpr:
		return constantExpr(x.Left) && constantExpr(x.Right)
	}
	return false
}
