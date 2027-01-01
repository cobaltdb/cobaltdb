package catalog

import (
	"errors"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// STATEMENT_DIGEST(s) and STATEMENT_DIGEST_TEXT(s): MySQL's digest of a
// statement given as a string (query.StatementDigest), the same as
// performance_schema.events_statements_summary_by_digest's DIGEST and
// DIGEST_TEXT. A string that is no single statement is 3676, as in
// MySQL, worded with the parser's error.

func init() {
	scalarFunctionHandlers["STATEMENT_DIGEST"] = func(args []interface{}) (interface{}, error) {
		return statementDigestOf(args, false)
	}
	scalarFunctionHandlers["STATEMENT_DIGEST_TEXT"] = func(args []interface{}) (interface{}, error) {
		return statementDigestOf(args, true)
	}
}

func statementDigestOf(args []interface{}, text bool) (interface{}, error) {
	if len(args) != 1 || args[0] == nil {
		return nil, nil
	}
	sql := ValueToStringKey(args[0])
	if strings.TrimSpace(strings.TrimRight(strings.TrimSpace(sql), ";")) == "" {
		return nil, digestParseError("Query was empty")
	}
	if _, err := query.Parse(sql); err != nil {
		var syn *query.SyntaxError
		if errors.As(err, &syn) {
			return nil, digestParseError(syn.MySQLMessage())
		}
		return nil, digestParseError(err.Error())
	}
	hash, digestText := query.StatementDigest(sql, false, false)
	if text {
		return digestText, nil
	}
	return hash, nil
}

func digestParseError(msg string) error {
	return errors.New("Could not parse argument to digest function: \"" + msg + "\".") //nolint:staticcheck // MySQL's message (3676)
}
