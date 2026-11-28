package engine

import (
	"fmt"
	"strings"
)

// Connection character sets. MySQL converts statement text from
// character_set_client and result values to character_set_results; a
// client that connects with latin1 (the mysql CLI in a container without
// a locale, older PHP applications, SET NAMES latin1) sends latin1 bytes
// and expects latin1 back. Text is stored as UTF-8 either way. The
// session keeps the two names (handshake, SET NAMES, SET CHARACTER SET,
// SET character_set_client / character_set_results); the MySQL protocol
// converts with them (pkg/protocol/mysql_charset.go). Only latin1 is
// converted: every other name is read and written as UTF-8.

// SetConnectionCharset sets character_set_client and character_set_results,
// as the handshake's character set and SET NAMES do.
func (s *Session) SetConnectionCharset(cs string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cs = normalizeCharsetName(cs)
	s.clientCharset, s.resultsCharset = cs, cs
	s.reportCharsetsLocked(true)
}

// SetConnectionCollation sets collation_connection to the collation the
// client announced in the handshake (MySQL does), which string literals
// and placeholders compare under; "" leaves the server's default.
func (s *Session) SetConnectionCollation(name string) {
	if name == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	s.systemVars["COLLATION_CONNECTION"] = name
}

// ClientLatin1 reports character_set_client latin1 (lock-free).
func (s *Session) ClientLatin1() bool { return s.clientLatin1.Load() }

// ResultsLatin1 reports character_set_results latin1 (lock-free).
func (s *Session) ResultsLatin1() bool { return s.resultsLatin1.Load() }

// syncLatin1Locked refreshes the lock-free flags.
func (s *Session) syncLatin1Locked() {
	s.clientLatin1.Store(s.clientCharset == "latin1")
	s.resultsLatin1.Store(s.resultsCharset == "latin1")
}

// ClientCharset is character_set_client ("" when the session never set one).
func (s *Session) ClientCharset() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.clientCharset
}

// ResultsCharset is character_set_results ("" when never set or NULL).
func (s *Session) ResultsCharset() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resultsCharset
}

// charsetStatementLocked applies SET NAMES cs [COLLATE c], SET CHARACTER
// SET cs and SET CHARSET cs, reporting whether variable was one of them.
func (s *Session) charsetStatementLocked(variable string) bool {
	fields := strings.Fields(variable)
	if len(fields) < 2 {
		return false
	}
	var cs string
	switch strings.ToUpper(fields[0]) {
	case "NAMES", "CHARSET":
		cs = fields[1]
	case "CHARACTER":
		if len(fields) < 3 || !strings.EqualFold(fields[1], "SET") {
			return false
		}
		cs = fields[2]
	default:
		return false
	}
	cs = normalizeCharsetName(cs)
	s.clientCharset, s.resultsCharset = cs, cs
	s.reportCharsetsLocked(true)
	// SET NAMES cs COLLATE c: @@collation_connection reads c.
	if strings.EqualFold(fields[0], "NAMES") && len(fields) >= 4 && strings.EqualFold(fields[2], "COLLATE") {
		if c := normalizeCollationName(fields[3]); c != "" {
			s.systemVars["COLLATION_CONNECTION"] = c
		}
	}
	return true
}

// setCharsetVariableLocked applies SET character_set_client /
// character_set_results; other names report false.
func (s *Session) setCharsetVariableLocked(name string, v interface{}) bool {
	cs := ""
	if v != nil {
		cs = normalizeCharsetName(fmt.Sprint(v))
	}
	switch name {
	case "CHARACTER_SET_CLIENT":
		s.clientCharset = cs
	case "CHARACTER_SET_RESULTS":
		s.resultsCharset = cs
	default:
		return false
	}
	s.reportCharsetsLocked(false)
	if name == "CHARACTER_SET_RESULTS" && v == nil {
		s.systemVars[name] = nil // SET character_set_results = NULL reads NULL
	}
	return true
}

// reportCharsetsLocked makes @@character_set_client/_results (and, for the
// handshake and SET NAMES, @@character_set_connection and
// @@collation_connection) read the session's character sets; unset ones
// read the server defaults.
func (s *Session) reportCharsetsLocked(connection bool) {
	s.syncLatin1Locked()
	if s.systemVars == nil {
		s.systemVars = make(map[string]interface{})
	}
	set := func(name, v string) {
		if v == "" {
			delete(s.systemVars, name)
		} else {
			s.systemVars[name] = v
		}
	}
	set("CHARACTER_SET_CLIENT", s.clientCharset)
	set("CHARACTER_SET_RESULTS", s.resultsCharset)
	if connection {
		set("CHARACTER_SET_CONNECTION", s.clientCharset)
		set("COLLATION_CONNECTION", charsetDefaultCollation[s.clientCharset])
	}
}

// normalizeCollationName is normalizeCharsetName for a collation name:
// utf8_x is utf8mb3_x.
func normalizeCollationName(c string) string {
	c = normalizeCharsetName(c)
	if rest, ok := strings.CutPrefix(c, "utf8_"); ok {
		return "utf8mb3_" + rest
	}
	return c
}

// charsetDefaultCollation is the collation_connection SET NAMES cs (and
// the handshake's character set) gives, MySQL's default collation of cs;
// utf8mb4 is not listed: it takes the server's default collation, which
// is what its literals compare under.
var charsetDefaultCollation = map[string]string{
	"latin1":  "latin1_swedish_ci",
	"utf8mb3": "utf8mb3_general_ci",
	"ascii":   "ascii_general_ci",
	"binary":  "binary",
}

// normalizeCharsetName lower-cases a character set name and drops quotes
// and a trailing comma; DEFAULT and NULL are "", and utf8 is utf8mb3, the
// name MySQL 8.4 reports for it.
func normalizeCharsetName(cs string) string {
	cs = strings.ToLower(strings.Trim(strings.TrimSpace(cs), "'\"`,;"))
	switch cs {
	case "default", "null":
		return ""
	case "utf8":
		return "utf8mb3"
	}
	return cs
}
