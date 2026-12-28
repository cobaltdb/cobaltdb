package catalog

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Statement clock and session time zone. NOW(), CURRENT_TIMESTAMP,
// CURDATE(), CURTIME() and DEFAULT/ON UPDATE CURRENT_TIMESTAMP read the
// time the statement began, in the session's time zone (MySQL's
// time_zone); UNIX_TIMESTAMP(datetime) and FROM_UNIXTIME read date-times
// in that zone; SYSDATE() reads the current time in it. The engine binds
// both to the executing goroutine (BindClock); parallel workers borrow the
// binding with the subquery cache (lendSubqueryCache). Unbound, the zone is
// UTC, the system_time_zone the server reports.

type statementClock struct {
	now time.Time
	loc *time.Location
	// rands holds the statement's seeded RAND(N) generators (shared with
	// parallel workers, which seeded RAND keeps off).
	rands *seededRands
}

var statementClocks sync.Map // goroutine id -> statementClock

// BindClock binds a statement clock in loc to the calling goroutine. A
// nested binding keeps the outer statement's clock.
func BindClock(loc *time.Location) func() {
	if loc == nil {
		loc = time.UTC
	}
	gid := goroutineID()
	if _, bound := statementClocks.Load(gid); bound {
		return func() {}
	}
	statementClocks.Store(gid, statementClock{now: time.Now().In(loc), loc: loc, rands: &seededRands{}})
	return func() { statementClocks.Delete(gid) }
}

// BindClockAt is BindClock with the statement's time fixed to at (the
// session's SET timestamp).
func BindClockAt(loc *time.Location, at time.Time) func() {
	if loc == nil {
		loc = time.UTC
	}
	gid := goroutineID()
	if _, bound := statementClocks.Load(gid); bound {
		return func() {}
	}
	statementClocks.Store(gid, statementClock{now: at.In(loc), loc: loc, rands: &seededRands{}})
	return func() { statementClocks.Delete(gid) }
}

func currentClock() (statementClock, bool) {
	v, ok := statementClocks.Load(goroutineID())
	if !ok {
		return statementClock{}, false
	}
	return v.(statementClock), true
}

// clockNow is the statement's start time in the session's zone.
func clockNow() time.Time {
	if c, ok := currentClock(); ok {
		return c.now
	}
	return time.Now().UTC()
}

// clockLocation is the session's time zone.
func clockLocation() *time.Location {
	if c, ok := currentClock(); ok {
		return c.loc
	}
	return time.UTC
}

var systemTimeZone atomic.Pointer[time.Location]

// SetSystemTimeZone sets the zone time_zone SYSTEM stands for where no
// session zone applies, CONVERT_TZ(..., 'SYSTEM', ...): the engine's
// Options.DefaultTimeZone, set when a database opens. It was the host's
// local zone, not the system_time_zone the server reports.
func SetSystemTimeZone(loc *time.Location) {
	systemTimeZone.Store(loc)
}

// systemLocation is the zone of time_zone SYSTEM (UTC unless set).
func systemLocation() *time.Location {
	if loc := systemTimeZone.Load(); loc != nil {
		return loc
	}
	return time.UTC
}

// zeroDateMode is the zero-date part of the statement's sql_mode, which
// STR_TO_DATE reads: NO_ZERO_DATE refuses a date with any zero part,
// NO_ZERO_IN_DATE one with a zero month or day (0000-00-00 aside).
type zeroDateMode struct{ noZeroInDate, noZeroDate bool }

var zeroDateModes sync.Map // goroutine id -> zeroDateMode

// BindZeroDateMode binds the session's NO_ZERO_IN_DATE and NO_ZERO_DATE to
// the calling goroutine; unbound code has both, MySQL's default sql_mode.
func BindZeroDateMode(noZeroInDate, noZeroDate bool) func() {
	gid := goroutineID()
	prev, had := zeroDateModes.Load(gid)
	zeroDateModes.Store(gid, zeroDateMode{noZeroInDate: noZeroInDate, noZeroDate: noZeroDate})
	return func() {
		if had {
			zeroDateModes.Store(gid, prev)
			return
		}
		zeroDateModes.Delete(gid)
	}
}

// zeroDateModeBound is the session's bound zero-date mode, false when no
// session bound one.
func zeroDateModeBound() (zeroDateMode, bool) {
	v, ok := zeroDateModes.Load(goroutineID())
	if !ok {
		return zeroDateMode{}, false
	}
	return v.(zeroDateMode), true
}

// refuses reports whether the mode refuses zero date z: NO_ZERO_DATE the
// date of zeros, NO_ZERO_IN_DATE another with a zero month or day.
func (m zeroDateMode) refuses(z zeroDate) bool {
	if z.year == 0 && z.month == 0 && z.day == 0 {
		return m.noZeroDate
	}
	return m.noZeroInDate && (z.month == 0 || z.day == 0)
}

func boundZeroDateMode() zeroDateMode {
	if v, ok := zeroDateModes.Load(goroutineID()); ok {
		return v.(zeroDateMode)
	}
	return zeroDateMode{noZeroInDate: true, noZeroDate: true}
}

// lendClock returns a function that binds the caller's clock to another
// goroutine (a parallel worker) and returns its release.
func lendClock() func() func() {
	c, ok := currentClock()
	strict, hasStrict := strictDivisions.Load(goroutineID())
	zeroDates, hasZeroDates := zeroDateModes.Load(goroutineID())
	weekFormat, hasWeekFormat := defaultWeekFormats.Load(goroutineID())
	locale, hasLocale := lcTimeNames.Load(goroutineID())
	modeFlags, hasModeFlags := sqlModeFlagSet.Load(goroutineID())
	warnings := lendWarnings()
	return func() func() {
		gid := goroutineID()
		release := []func(){warnings()}
		if hasZeroDates {
			if _, has := zeroDateModes.LoadOrStore(gid, zeroDates); !has {
				release = append(release, func() { zeroDateModes.Delete(gid) })
			}
		}
		if hasLocale {
			if _, has := lcTimeNames.LoadOrStore(gid, locale); !has {
				release = append(release, func() { lcTimeNames.Delete(gid) })
			}
		}
		if hasWeekFormat {
			if _, has := defaultWeekFormats.LoadOrStore(gid, weekFormat); !has {
				release = append(release, func() { defaultWeekFormats.Delete(gid) })
			}
		}
		if hasModeFlags {
			if _, has := sqlModeFlagSet.LoadOrStore(gid, modeFlags); !has {
				release = append(release, func() { sqlModeFlagSet.Delete(gid) })
			}
		}
		if ok {
			if _, has := statementClocks.LoadOrStore(gid, c); !has {
				release = append(release, func() { statementClocks.Delete(gid) })
			}
		}
		if hasStrict {
			if _, has := strictDivisions.LoadOrStore(gid, strict); !has {
				release = append(release, func() { strictDivisions.Delete(gid) })
			}
		}
		return func() {
			for _, r := range release {
				r()
			}
		}
	}
}

// Division by zero follows MySQL's strict mode with
// ERROR_FOR_DIVISION_BY_ZERO: NULL in queries (SELECT, SET, DO), error
// 1365 in data-change statements (INSERT/UPDATE/DELETE, their WHERE and
// INSERT ... SELECT, DDL computing values) unless IGNORE. The engine binds
// the statement's kind (BindStrictDivision); unbound evaluation is strict.

var strictDivisions sync.Map // goroutine id -> *strictStatement

// strictStatement is a bound statement's strictness (BindStrictDivision)
// and the first conversion its strictness makes an error
// (noteConversion), shared with its parallel workers.
type strictStatement struct {
	strict bool
	mu     sync.Mutex
	err    error
}

// BindStrictDivision binds whether division by zero fails on the calling
// goroutine; the returned function restores the outer binding.
func BindStrictDivision(strict bool) func() {
	gid := goroutineID()
	prev, had := strictDivisions.Load(gid)
	st := &strictStatement{strict: strict}
	strictDivisions.Store(gid, st)
	return func() {
		st.mu.Lock()
		if st.err != nil {
			st.err = nil
			pendingConversions.Add(-1)
		}
		st.mu.Unlock()
		if had {
			strictDivisions.Store(gid, prev)
			return
		}
		strictDivisions.Delete(gid)
	}
}

// divisionByZero is the result of a division by zero: NULL, or MySQL's
// 1365 where the statement is strict.
func divisionByZero() (interface{}, error) {
	if boundSQLModeFlags().NoDivisionByZeroCheck {
		return nil, nil
	}
	if v, ok := strictDivisions.Load(goroutineID()); ok && !v.(*strictStatement).strict {
		noteWarning(errDivisionByZero)
		return nil, nil
	}
	return nil, errDivisionByZero
}

// invalidLogarithm is the result of LN/LOG/LOG2/LOG10 of a value that is
// not positive (or LOG of base 1): NULL with MySQL's 3020 warning, or the
// error in a data change of a strict statement, which MySQL's strict
// mode turns the warning into. Unbound evaluation warns.
func invalidLogarithm() (interface{}, error) {
	if v, ok := strictDivisions.Load(goroutineID()); ok && v.(*strictStatement).strict {
		return nil, errInvalidLogarithm
	}
	noteWarning(errInvalidLogarithm)
	return nil, nil
}

// noteConversion records cond, a conversion warning MySQL's strict mode
// turns into an error in a data change ("Truncated incorrect DOUBLE value"
// for 'abc' = 0 in a DELETE's WHERE, CAST('5z' AS SIGNED) in an INSERT):
// in a strict data-change statement it becomes the statement's error
// (StrictConversionError, the first one), elsewhere a warning. Callers
// that cannot return an error use it: the engine fails the statement once
// it ran, and its rollback undoes what it wrote.
func noteConversion(cond error) {
	if v, ok := strictDivisions.Load(goroutineID()); ok {
		if st := v.(*strictStatement); st.strict {
			st.mu.Lock()
			if st.err == nil {
				st.err = &ConversionError{err: cond}
				pendingConversions.Add(1)
			}
			st.mu.Unlock()
			return
		}
	}
	noteWarning(cond)
}

// NoteConversion is noteConversion for the query package's conversions
// (query.ConversionNoter).
func (ctx *EvalContext) NoteConversion(err error) { noteConversion(err) }

// NoteWarning records a plain warning (query.WarningNoter).
func (ctx *EvalContext) NoteWarning(err error) { noteWarning(err) }

// StrictCharsetCast records warning 1300 for a CAST AS CHAR of bytes that
// are no UTF-8 and reports whether the session is strict
// (query.CharsetCastEvaluator); unbound code is strict.
func (ctx *EvalContext) StrictCharsetCast(err error) bool {
	noteWarning(err)
	return !boundSQLModeFlags().NotStrict
}

// WarningRowNumber is the row a warning names (query.WarningRowEvaluator).
func (ctx *EvalContext) WarningRowNumber() int { return warningRowNumber() }

// pendingConversions counts bound statements holding a conversion error,
// so the writers' checks (pendingConversionError) cost an atomic load.
var pendingConversions atomic.Int64

// ConversionError is a conversion warning that failed a strict data-change
// statement (noteConversion): MySQL's 1292 "Truncated incorrect DOUBLE
// value: 'abc'" for a DELETE ... WHERE s = 0 over a row holding 'abc'.
type ConversionError struct{ err error }

func (e *ConversionError) Error() string { return e.err.Error() }
func (e *ConversionError) Unwrap() error { return e.err }

// StrictConversionError is the first conversion error noteConversion
// recorded for the calling goroutine's statement, nil without one.
func StrictConversionError() error {
	if pendingConversions.Load() == 0 {
		return nil
	}
	if v, ok := strictDivisions.Load(goroutineID()); ok {
		st := v.(*strictStatement)
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.err != nil {
			return st.err
		}
	}
	return nil
}

var errInvalidLogarithm = errors.New("Invalid argument for logarithm") //nolint:staticcheck // MySQL's message (3020)

var errDivisionByZero = fmt.Errorf("division by zero") // MySQL 1365 (the protocol words it "Division by 0")

// defaultWeekFormats holds the session's @@default_week_format, the mode
// WEEK(date) uses without one (BindDefaultWeekFormat).
var defaultWeekFormats sync.Map // goroutine id -> int

// BindDefaultWeekFormat binds the WEEK() mode of a one-argument call on the
// calling goroutine; the returned function restores the outer binding.
func BindDefaultWeekFormat(mode int) func() {
	gid := goroutineID()
	prev, had := defaultWeekFormats.Load(gid)
	defaultWeekFormats.Store(gid, mode)
	return func() {
		if had {
			defaultWeekFormats.Store(gid, prev)
			return
		}
		defaultWeekFormats.Delete(gid)
	}
}

// boundDefaultWeekFormat is the bound default WEEK() mode (0 unbound).
func boundDefaultWeekFormat() int {
	if v, ok := defaultWeekFormats.Load(goroutineID()); ok {
		return v.(int)
	}
	return 0
}

// SQLModeFlags are sql_mode switches the evaluator reads per statement.
type SQLModeFlags struct {
	// NoUnsignedSubtraction: a subtraction with an UNSIGNED operand is
	// signed (CAST(1 AS UNSIGNED) - 2 is -1, not 1690).
	NoUnsignedSubtraction bool
	// TimeTruncateFractional: fractional seconds written to a TIME,
	// DATETIME or TIMESTAMP column are cut, not rounded.
	TimeTruncateFractional bool
	// OnlyFullGroupBy: grouped queries name only grouped or functionally
	// dependent columns outside aggregates (1055/1140,
	// catalog_group_check.go). Bound only for sessions that enforce it
	// (engine.Session.SetOnlyFullGroupByChecks: the MySQL protocol's).
	OnlyFullGroupBy bool
	// GroupByChecks: the session enforces ONLY_FULL_GROUP_BY when its
	// sql_mode has it, so a stored function or trigger body is checked
	// under the mode it was created with (bindRoutineGroupMode).
	GroupByChecks bool
	// NotStrict: the session's sql_mode has no strict mode, so CAST(x AS
	// CHAR) of bytes that are no UTF-8 is the text before them, not NULL
	// (StrictCharsetCast).
	NotStrict bool
	// NoDivisionByZeroCheck: the session's sql_mode has no
	// ERROR_FOR_DIVISION_BY_ZERO, so a division by zero is NULL with no
	// warning or error, in data changes too.
	NoDivisionByZeroCheck bool
	// DivPrecisionIncrement is the session's @@div_precision_increment
	// plus one (0: unset, MySQL's default 4): the digits a division and
	// AVG add to their scale (DivPrecisionIncrement()).
	DivPrecisionIncrement int
	// AllowInvalidDates: a DATE or DATETIME column takes any day 1-31 of
	// any month ('2024-02-31'), as MySQL's ALLOW_INVALID_DATES does.
	AllowInvalidDates bool
	// HighNotPrecedence and RealAsFloat are sql_mode's
	// HIGH_NOT_PRECEDENCE and REAL_AS_FLOAT, read by the parser
	// (query.ParseOptions).
	HighNotPrecedence bool
	RealAsFloat       bool
	// AutoIncrementIncrement and AutoIncrementOffset are the session's
	// auto_increment_increment and auto_increment_offset (0: 1), the
	// series generated AUTO_INCREMENT values take (autoIncrementStep).
	AutoIncrementIncrement int64
	AutoIncrementOffset    int64
}

var sqlModeFlagSet sync.Map // goroutine id -> SQLModeFlags

// DivPrecisionIncrement is the bound statement's div_precision_increment
// (MySQL's default 4 unbound): a division's scale is the dividend's plus
// it, AVG's the argument's plus it, and do_div_mod computes with it.
func DivPrecisionIncrement() int {
	if f := boundSQLModeFlags(); f.DivPrecisionIncrement > 0 {
		return f.DivPrecisionIncrement - 1
	}
	return 4
}

func init() { query.SetDivPrecisionIncrementSource(DivPrecisionIncrement) }

// BindSQLModeFlags binds the session's sql_mode switches on the calling
// goroutine; the returned function restores the outer binding.
func BindSQLModeFlags(f SQLModeFlags) func() {
	gid := goroutineID()
	prev, had := sqlModeFlagSet.Load(gid)
	sqlModeFlagSet.Store(gid, f)
	return func() {
		if had {
			sqlModeFlagSet.Store(gid, prev)
			return
		}
		sqlModeFlagSet.Delete(gid)
	}
}

// boundSQLModeFlags is the bound sql_mode switches (all off unbound).
func boundSQLModeFlags() SQLModeFlags {
	if v, ok := sqlModeFlagSet.Load(goroutineID()); ok {
		return v.(SQLModeFlags)
	}
	return SQLModeFlags{}
}
