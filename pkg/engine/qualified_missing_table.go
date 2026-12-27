package engine

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// The engine has one database and reads db.t as t whatever db is (the
// parser drops schema qualifiers). A statement naming a table that does
// not exist through a qualifier is reported as MySQL reports it: 1049
// Unknown database for a name that is no database's, else 1146 naming
// the table by the qualifier written (Table 'sys.version' doesn't exist),
// not by the session's database.

var missingTableName = regexp.MustCompile(`(?i)table '([^']+)' (?:not found|doesn't exist|does not exist)`)

// missingRoutineName matches the catalog's errors for a function or
// procedure that does not exist.
var missingRoutineName = regexp.MustCompile(`^(?:unknown function: (\S+)|procedure (\S+) not found)$`)

// systemSchemas are MySQL's own databases, which always exist there.
var systemSchemas = map[string]bool{"mysql": true, "performance_schema": true, "sys": true}

func (db *DB) qualifiedMissingTable(ctx context.Context, sql string, err error) error {
	if err == nil {
		return err
	}
	if !strings.Contains(sql, ".") {
		return writtenMissingFunction(ctx, sql, err)
	}
	var coded *CodedError
	if errors.As(err, &coded) {
		return err
	}
	// The catalog's "table 't' not found", wrapped or not, and
	// ErrTableNotFound named by nameMissingObject.
	if r := missingRoutineName.FindStringSubmatch(err.Error()); r != nil {
		if qerr := qualifiedMissingRoutine(sql, r, err); qerr != err { //nolint:errorlint // unchanged when no qualifier names it
			return qerr
		}
		return writtenMissingFunction(ctx, sql, err)
	}
	m := missingTableName.FindStringSubmatch(err.Error())
	if m == nil {
		return err
	}
	name := m[1]
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	tokens, terr := query.Tokenize(sql)
	if terr != nil {
		return err
	}
	isName := func(t query.Token) bool { return t.Type == query.TokenIdentifier || t.Quoted }
	for i := 0; i+2 < len(tokens); i++ {
		q, dot, t := tokens[i], tokens[i+1], tokens[i+2]
		if !isName(q) || dot.Type != query.TokenDot || !strings.EqualFold(t.Literal, name) {
			continue
		}
		if i+3 < len(tokens) && tokens[i+3].Type == query.TokenDot {
			continue // q.t.column: q names a table
		}
		if i > 0 && tokens[i-1].Type == query.TokenDot {
			continue
		}
		qual := q.Literal
		if strings.EqualFold(qual, "information_schema") {
			return &CodedError{Code: 1109, Msg: "Unknown table '" + strings.ToUpper(t.Literal) + "' in information_schema", Err: err}
		}
		if !db.namesDatabase(ctx, qual) {
			return &CodedError{Code: 1049, Msg: "Unknown database '" + qual + "'", Err: err}
		}
		return &CodedError{Code: 1146, Msg: "Table '" + qual + "." + t.Literal + "' doesn't exist", Err: err}
	}
	return writtenMissingFunction(ctx, sql, err)
}

// writtenMissingFunction is MySQL's 1305 for a function that does not
// exist, naming it as the statement writes it (FUNCTION db.NoSuchFn):
// the catalog's error has the upper-cased name.
func writtenMissingFunction(ctx context.Context, sql string, err error) error {
	m := missingRoutineName.FindStringSubmatch(err.Error())
	if m == nil || m[1] == "" {
		return err
	}
	tokens, terr := query.Tokenize(sql)
	if terr != nil {
		return err
	}
	for i := 0; i+1 < len(tokens); i++ {
		n := tokens[i]
		if strings.EqualFold(n.Literal, m[1]) && tokens[i+1].Type == query.TokenLParen && (i == 0 || tokens[i-1].Type != query.TokenDot) {
			return &CodedError{Code: 1305, Msg: "FUNCTION " + schemaName(ctx) + "." + n.Literal + " does not exist", Err: err}
		}
	}
	return err
}

// namesDatabase reports whether name is a database's name: this one's,
// another's of a multi-database server, or one of MySQL's own.
func (db *DB) namesDatabase(ctx context.Context, name string) bool {
	if systemSchemas[strings.ToLower(name)] || db.KnowsDatabaseName(name) {
		return true
	}
	current := catalog.DefaultSchemaName
	if sess := sessionFrom(ctx); sess != nil && sess.Database() != "" {
		current = sess.Database()
	}
	for _, n := range db.catalog.DatabaseNames(current) {
		if strings.EqualFold(n, name) {
			return true
		}
	}
	return false
}

// qualifiedMissingRoutine names a missing function or procedure called
// through a qualifier by it (FUNCTION nosuch.f does not exist), as MySQL
// does whether or not the database exists.
func qualifiedMissingRoutine(sql string, m []string, err error) error {
	kind, name := "FUNCTION", m[1]
	if name == "" {
		kind, name = "PROCEDURE", m[2]
	}
	tokens, terr := query.Tokenize(sql)
	if terr != nil {
		return err
	}
	for i := 0; i+3 < len(tokens); i++ {
		q, dot, n, open := tokens[i], tokens[i+1], tokens[i+2], tokens[i+3]
		if (q.Type == query.TokenIdentifier || q.Quoted) && dot.Type == query.TokenDot &&
			strings.EqualFold(n.Literal, name) && (open.Type == query.TokenLParen || kind == "PROCEDURE") &&
			(i == 0 || tokens[i-1].Type != query.TokenDot) {
			return &CodedError{Code: 1305, Msg: kind + " " + q.Literal + "." + n.Literal + " does not exist", Err: err}
		}
	}
	return err
}
