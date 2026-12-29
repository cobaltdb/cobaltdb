package engine

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/charset"
)

// Connection character sets. MySQL converts statement text from
// character_set_client and result values to character_set_results; a
// client that connects with latin1 (the mysql CLI in a container without
// a locale, older PHP applications, SET NAMES latin1) sends latin1 bytes
// and expects latin1 back. Text is stored as UTF-8 either way. The
// session keeps the two names (handshake, SET NAMES, SET CHARACTER SET,
// SET character_set_client / character_set_results); the MySQL protocol
// converts with their codecs (pkg/charset, MySQL 8.4's tables):
// utf8mb4/utf8mb3 text is UTF-8 already and binary is passed through.

// SetConnectionCharset sets character_set_client and character_set_results,
// as the handshake's character set and SET NAMES do.
func (s *Session) SetConnectionCharset(cs string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cs = normalizeCharsetName(cs)
	s.clientCharset, s.resultsCharset = cs, cs
	s.resultsCollation = ""
	s.reportCharsetsLocked(true)
}

// ResultsCollationID is the collation id result metadata gives text
// columns: character_set_results' collation as it was set (MySQL keeps
// the handshake's or SET NAMES cs COLLATE c's, else the set's default:
// utf8mb4_0900_ai_ci, 255); 0 when character_set_results is NULL or
// unset.
func (s *Session) ResultsCollationID() uint16 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.resultsCharset == "" {
		return 0
	}
	name := s.resultsCollation
	if name == "" {
		name = catalog.MySQLDefaultCollation(s.resultsCharset)
	}
	return catalog.MySQLCollationID(name)
}

// collationOfCharset reports whether collation name belongs to cs.
func collationOfCharset(name, cs string) bool {
	if cs == "binary" {
		return strings.EqualFold(name, "binary")
	}
	return strings.HasPrefix(strings.ToLower(name), cs+"_")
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
	if collationOfCharset(name, s.resultsCharset) {
		s.resultsCollation = name
	}
}

// ClientCodec converts statement text from character_set_client; nil when
// it is UTF-8 already (lock-free).
func (s *Session) ClientCodec() *charset.Codec { return s.clientCodec.Load() }

// ResultsCodec converts result text to character_set_results; nil when
// it is sent as stored (lock-free).
func (s *Session) ResultsCodec() *charset.Codec { return s.resultsCodec.Load() }

// syncCodecsLocked refreshes the lock-free codecs.
func (s *Session) syncCodecsLocked() {
	client := charset.Lookup(s.clientCharset)
	if client != nil && !charset.ClientAllowed(client.Name()) {
		client = nil
	}
	s.clientCodec.Store(client)
	s.resultsCodec.Store(charset.Lookup(s.resultsCharset))
}

// CharsetStatementError is MySQL's error for SET NAMES cs, SET CHARACTER
// SET cs or SET CHARSET cs naming a character set it does not know (1115)
// or one that cannot be a client character set (1231); nil for other
// statements.
func CharsetStatementError(variable string) error {
	fields := strings.Fields(variable)
	if len(fields) < 2 {
		return nil
	}
	cs := fields[1]
	switch strings.ToUpper(fields[0]) {
	case "NAMES", "CHARSET":
	case "CHARACTER":
		if len(fields) < 3 || !strings.EqualFold(fields[1], "SET") {
			return nil
		}
		cs = fields[2]
	default:
		return nil
	}
	return charsetValueError("character_set_client", cs)
}

// charsetValueError checks a value given to a character set variable
// (character_set_client, _results, _connection).
func charsetValueError(variable, value string) error {
	cs := normalizeCharsetName(value)
	if cs == "" {
		return nil // DEFAULT
	}
	if !charset.Known(cs) {
		return fmt.Errorf("Unknown character set: '%s'", strings.Trim(strings.TrimSpace(value), "'\"`,;")) //nolint:staticcheck // MySQL's message (1115)
	}
	if variable != "character_set_results" && !charset.ClientAllowed(cs) {
		return fmt.Errorf("Variable '%s' can't be set to the value of '%s'", variable, cs) //nolint:staticcheck // MySQL's message (1231)
	}
	return nil
}

// CharsetVariableError checks SET character_set_client/_results/
// _connection = value (nil for other variables and NULL).
func CharsetVariableError(name string, v interface{}) error {
	switch name {
	case "CHARACTER_SET_CLIENT", "CHARACTER_SET_RESULTS", "CHARACTER_SET_CONNECTION":
		if v == nil {
			return nil
		}
		return charsetValueError(strings.ToLower(name), fmt.Sprint(v))
	}
	return nil
}

// numericCharsetValue reads a collation id assigned to a character set
// or collation variable as MySQL does (mysqlbinlog writes SET
// @@session.character_set_client=255,@@session.collation_connection=255):
// the collation's character set, or the collation's name; an unknown id
// is 1115 or 1273. Other values are returned as they are.
func numericCharsetValue(name string, v interface{}) (interface{}, error) {
	var id int64
	switch x := v.(type) {
	case int64:
		id = x
	case uint64:
		id = int64(x & (1<<62 - 1))
		if x >= 1<<62 {
			id = -1
		}
	default:
		return v, nil
	}
	var c charset.Collation
	ok := id >= 0 && id <= 255
	if ok {
		c, ok = charset.CollationByID(byte(id))
	}
	switch name {
	case "CHARACTER_SET_CLIENT", "CHARACTER_SET_RESULTS", "CHARACTER_SET_CONNECTION",
		"CHARACTER_SET_SERVER", "CHARACTER_SET_DATABASE":
		if !ok {
			return nil, fmt.Errorf("Unknown character set: '%d'", id) //nolint:staticcheck // MySQL's message (1115)
		}
		return c.Charset, nil
	case "COLLATION_CONNECTION", "COLLATION_SERVER", "COLLATION_DATABASE":
		if !ok {
			return nil, fmt.Errorf("Unknown collation: '%d'", id) //nolint:staticcheck // MySQL's message (1273)
		}
		return c.Name, nil
	}
	return v, nil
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
	s.resultsCollation = ""
	s.reportCharsetsLocked(true)
	// SET NAMES cs COLLATE c: @@collation_connection reads c, and result
	// metadata names c.
	if strings.EqualFold(fields[0], "NAMES") && len(fields) >= 4 && strings.EqualFold(fields[2], "COLLATE") {
		if c := normalizeCollationName(fields[3]); c != "" {
			s.systemVars["COLLATION_CONNECTION"] = c
			if collationOfCharset(c, cs) {
				s.resultsCollation = c
			}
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
		s.resultsCharset, s.resultsCollation = cs, ""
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
	s.syncCodecsLocked()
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
		set("COLLATION_CONNECTION", connectionCollationOf(s.clientCharset))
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

// connectionCollationOf is the collation_connection SET NAMES cs (and the
// handshake's character set) gives, MySQL's default collation of cs;
// utf8mb4 has none here: it takes the server's default collation, which
// is what its literals compare under.
func connectionCollationOf(cs string) string {
	if cs == "utf8mb4" {
		return ""
	}
	name, _ := charset.DefaultCollation(cs)
	return name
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
