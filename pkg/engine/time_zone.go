package engine

import (
	"context"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"math"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // named zones (Europe/Istanbul) without system tzdata

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// Session time zones (MySQL's time_zone). SET time_zone = '+03:00' |
// 'Europe/Istanbul' | 'SYSTEM' gives the session's NOW(), CURDATE(),
// CURRENT_TIMESTAMP defaults, UNIX_TIMESTAMP(datetime) and FROM_UNIXTIME
// that zone (catalog.BindClock, bound per statement in DB.execute and
// DB.query). SYSTEM is Options.DefaultTimeZone, UTC by default - the
// system_time_zone the server reports. TIMESTAMP columns are stored and
// returned as written, not converted between zones.

// ParseTimeZone reads a MySQL time zone: SYSTEM (system, nil for UTC),
// an offset [+-]HH:MM, or a zone name.
func ParseTimeZone(name string, system *time.Location) (*time.Location, error) {
	n := strings.TrimSpace(name)
	if system == nil {
		system = time.UTC
	}
	switch {
	case n == "" || strings.EqualFold(n, "SYSTEM"):
		return system, nil
	case strings.EqualFold(n, "UTC"):
		return time.UTC, nil
	case (n[0] == '+' || n[0] == '-') && strings.Contains(n, ":"):
		parts := strings.SplitN(n[1:], ":", 2)
		h, err1 := strconv.Atoi(parts[0])
		m, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil || h > 14 || m > 59 || (h == 14 && m > 0) {
			break
		}
		secs := h*3600 + m*60
		if n[0] == '-' {
			if h > 13 || (h == 13 && m > 59) {
				break
			}
			secs = -secs
		}
		return time.FixedZone(n, secs), nil
	default:
		if loc, err := time.LoadLocation(n); err == nil {
			return loc, nil
		}
	}
	return nil, fmt.Errorf("Unknown or incorrect time zone: '%s'", name) //nolint:staticcheck // MySQL's message (1298)
}

// systemLocation is the zone SYSTEM stands for.
func (db *DB) systemLocation() *time.Location {
	if db.systemTZ != nil {
		return db.systemTZ
	}
	return time.UTC
}

// statementLocation is the time zone of ctx's session.
func (db *DB) statementLocation(ctx context.Context) *time.Location {
	if sess := sessionFrom(ctx); sess != nil {
		if name, ok := sess.timeZone(); ok {
			if loc, err := ParseTimeZone(name, db.systemLocation()); err == nil {
				return loc
			}
		}
	}
	return db.systemLocation()
}

// bindStatementClock binds the statement clock for ctx's session.
func (db *DB) bindStatementClock(ctx context.Context) func() {
	sess := sessionFrom(ctx)
	var release func()
	if at, ok := sess.fixedTimestamp(); ok {
		release = catalog.BindClockAt(db.statementLocation(ctx), at)
	} else {
		release = catalog.BindClock(db.statementLocation(ctx))
	}
	if sess != nil {
		// Trigger bodies read and set the session's @variables.
		releaseVars := catalog.BindUserVariableStore(sess)
		releaseDepth := func() {}
		if n, ok := sess.cteMaxRecursionDepth(); ok {
			releaseDepth = catalog.BindCTEMaxRecursionDepth(n)
		}
		releaseConcat := catalog.BindGroupConcatMaxLen(sess.groupConcatMaxLen())
		releaseColl := func() {}
		if c := sess.connectionCollation(); c != "" {
			releaseColl = catalog.BindConnectionCollation(c)
		}
		releaseZero := catalog.BindZeroDateMode(sess.zeroDateMode())
		releaseWeek := catalog.BindDefaultWeekFormat(sess.defaultWeekFormat())
		releaseLocale := catalog.BindLCTimeNames(sess.lcTimeNames())
		releaseModes := catalog.BindSQLModeFlags(sess.sqlModeFlags())
		return func() {
			releaseLocale()
			releaseWeek()
			releaseModes()
			releaseZero()
			releaseColl()
			releaseConcat()
			releaseDepth()
			releaseVars()
			release()
		}
	}
	return release
}

// zeroDateMode reports NO_ZERO_IN_DATE and NO_ZERO_DATE in the session's
// sql_mode (the server's default has both).
func (s *Session) zeroDateMode() (noZeroInDate, noZeroDate bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mode, ok := s.systemVars["SQL_MODE"].(string)
	if !ok {
		return true, true
	}
	for _, m := range strings.Split(mode, ",") {
		switch strings.TrimSpace(m) {
		case "NO_ZERO_IN_DATE":
			noZeroInDate = true
		case "NO_ZERO_DATE":
			noZeroDate = true
		case "TRADITIONAL":
			noZeroInDate, noZeroDate = true, true
		}
	}
	return noZeroInDate, noZeroDate
}

// connectionCollation is the session's collation_connection when set
// (SET NAMES ... COLLATE, SET collation_connection, latin1), else "".
func (s *Session) connectionCollation() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.systemVars["COLLATION_CONNECTION"].(string); ok {
		return v
	}
	return ""
}

// maxExecutionTime is the session's @@max_execution_time (0: none).
func (s *Session) maxExecutionTime() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.systemVars["MAX_EXECUTION_TIME"]; ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n > 0 {
			return time.Duration(n) * time.Millisecond
		}
	}
	return 0
}

// groupConcatMaxLen is the session's @@group_concat_max_len (MySQL's
// default 1024).
func (s *Session) groupConcatMaxLen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.systemVars["GROUP_CONCAT_MAX_LEN"]; ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 4 {
			return int(min(n, 1<<31))
		}
	}
	return 1024
}

// cteMaxRecursionDepth is the session's SET cte_max_recursion_depth.
func (s *Session) cteMaxRecursionDepth() (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.systemVars["CTE_MAX_RECURSION_DEPTH"]
	if !ok || v == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64)
	if err != nil || n < 0 || n > 4294967295 {
		return 0, false
	}
	return int(n), true
}

// timeZone is the session's SET time_zone value.
func (s *Session) timeZone() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.systemVars["TIME_ZONE"]
	if !ok || v == nil {
		return "", false
	}
	return fmt.Sprint(v), true
}

// fixedTimestamp is the session's SET timestamp = n: the time NOW() and
// the rest of the statement clock return (MySQL's mysqlbinlog replays and
// tests set it). A nil session or an unset timestamp is not fixed.
func (s *Session) fixedTimestamp() (time.Time, bool) {
	if s == nil {
		return time.Time{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.systemVars["TIMESTAMP"].(float64)
	if !ok || v <= 0 {
		return time.Time{}, false
	}
	sec := math.Floor(v)
	return time.Unix(int64(sec), int64(math.Round((v-sec)*1e6))*1000), true
}

// defaultWeekFormat is the session's @@default_week_format (0-7, 0 by
// default), the mode of WEEK(date).
// lcTimeNames is the session's lc_time_names ("" when never set: en_US).
func (s *Session) lcTimeNames() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.systemVars["LC_TIME_NAMES"]; ok {
		if name, ok := v.(string); ok {
			return name
		}
	}
	return ""
}

// lcTimeNamesValue is a SET lc_time_names value as a locale's name: an
// integer is MySQL's locale id, text a name (case ignored); others are
// 1649, NULL 1231 and a DOUBLE or DECIMAL 1232, as in MySQL.
func lcTimeNamesValue(v interface{}) (interface{}, error) {
	return localeVariableValue("lc_time_names", v)
}

// localeVariableValue is lcTimeNamesValue for variable (lc_time_names,
// lc_messages).
func localeVariableValue(variable string, v interface{}) (interface{}, error) {
	switch x := v.(type) {
	case nil:
		return nil, fmt.Errorf("Variable '%s' can't be set to the value of 'NULL'", variable) //nolint:staticcheck // MySQL's message (1231)
	case int64:
		if name, ok := catalog.LocaleByID(x); ok {
			return name, nil
		}
	case uint64:
		if x < 1<<62 {
			if name, ok := catalog.LocaleByID(int64(x)); ok {
				return name, nil
			}
		}
	case bool:
		if x {
			return "en_GB", nil
		}
		return "en_US", nil
	case float64, float32, query.Decimal:
		return nil, fmt.Errorf("Incorrect argument type to variable '%s'", variable) //nolint:staticcheck // MySQL's message (1232)
	default:
		text := fmt.Sprint(v)
		if strings.EqualFold(text, "DEFAULT") {
			return "en_US", nil
		}
		if name, ok := catalog.LookupLocale(text); ok {
			return name, nil
		}
	}
	return nil, fmt.Errorf("Unknown locale: '%v'", v) //nolint:staticcheck // MySQL's message (1649)
}

func (s *Session) defaultWeekFormat() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.systemVars["DEFAULT_WEEK_FORMAT"]; ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v)), 10, 64); err == nil && n >= 0 && n <= 7 {
			return int(n)
		}
	}
	return 0
}
