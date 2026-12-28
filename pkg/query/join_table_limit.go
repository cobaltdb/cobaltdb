package query

import "errors"

// maxJoinTables is MySQL's MAX_TABLES less its pseudo-table bits: a query
// block may join at most 61 tables.
const maxJoinTables = 61

// maxSelectNesting is the query blocks MySQL nests: the outermost and 63
// more (MAX_SELECT_NESTING).
const maxSelectNesting = 64

// errSelectNesting is MySQL's 1473.
var errSelectNesting = errors.New("Too high level of nesting for select") //nolint:staticcheck // MySQL's message (1473)

// errTooManyTables is MySQL's 1116.
var errTooManyTables = errors.New("Too many tables; MySQL can only use 61 tables in a join") //nolint:staticcheck // MySQL's message (1116)

// refTableCount is the tables ref puts in its query block: a parenthesized
// join its tables, anything else (a table, view, derived table or
// JSON_TABLE) one. MySQL merges a view or derived table only when its
// tables still fit, so counting either as one gives its answer.
func refTableCount(ref *TableRef) int {
	if ref == nil {
		return 0
	}
	if ref.JoinGroup != nil {
		return joinedTableCount(ref.JoinGroup.From, ref.JoinGroup.Joins)
	}
	return 1
}

func joinedTableCount(from *TableRef, joins []*JoinClause) int {
	n := refTableCount(from)
	for _, j := range joins {
		if j != nil {
			n += refTableCount(j.Table)
		}
	}
	return n
}

// tooManyTablesError is 1116 for a SELECT block, multi-table UPDATE or
// multi-table DELETE joining more than 61 tables (subqueries are blocks of
// their own, checked when they are parsed).
func tooManyTablesError(stmt Statement) error {
	n := 0
	switch s := stmt.(type) {
	case *SelectStmt:
		n = joinedTableCount(s.From, s.Joins)
	case *UpdateStmt:
		n = 1 + joinedTableCount(s.From, s.Joins)
	case *DeleteStmt:
		n = 1
		for _, u := range s.Using {
			n += refTableCount(u)
		}
	}
	if n > maxJoinTables {
		return errTooManyTables
	}
	return nil
}

// withTableLimit returns a parsed UPDATE or DELETE, or 1116 when it joins
// too many tables.
func withTableLimit[T Statement](stmt T, err error) (Statement, error) {
	if err != nil {
		return nil, err
	}
	if err := tooManyTablesError(stmt); err != nil {
		return nil, err
	}
	return stmt, nil
}
