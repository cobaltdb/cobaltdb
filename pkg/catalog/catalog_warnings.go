package catalog

import (
	"fmt"
	"sync"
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
}

func (s *warningSink) add(level string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
		s.conds, s.count = nil, 0
		s.mu.Unlock()
	}
}
