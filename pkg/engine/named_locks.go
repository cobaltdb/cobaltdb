package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL named (advisory) locks: GET_LOCK, RELEASE_LOCK, IS_FREE_LOCK,
// IS_USED_LOCK and RELEASE_ALL_LOCKS. Migration tools take one before
// changing the schema (Rails, Flyway, golang-migrate) and failed with
// "unknown function: GET_LOCK". A lock belongs to a session and is
// re-entrant within it; it is released by RELEASE_LOCK or when the session
// ends (ReleaseSessionLocks). The functions run in the engine, where the
// session is known, and only as top-level items of a SELECT without FROM,
// which is how clients use them.

type namedLock struct {
	owner *Session
	count int
	freed chan struct{} // closed when the lock is released
}

// namedLocks is the server-wide table of held locks; the zero value is
// ready to use.
type namedLocks struct {
	mu   sync.Mutex
	held map[string]*namedLock
}

// maxNamedLockName is MySQL's limit on a lock name.
const maxNamedLockName = 64

func namedLockKey(name string) (string, error) {
	if name == "" || len(name) > maxNamedLockName {
		return "", fmt.Errorf("incorrect user-level lock name '%s'", name)
	}
	return strings.ToLower(name), nil // MySQL lock names are case-insensitive
}

// acquire takes the lock for s, waiting up to timeout (negative: no
// limit). It reports false when the wait timed out.
func (l *namedLocks) acquire(ctx context.Context, s *Session, name string, timeout time.Duration) (bool, error) {
	key, err := namedLockKey(name)
	if err != nil {
		return false, err
	}
	var deadline <-chan time.Time
	if timeout >= 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		deadline = timer.C
	}
	for {
		l.mu.Lock()
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return false, err
		}
		if l.held == nil {
			l.held = make(map[string]*namedLock)
		}
		lock := l.held[key]
		if lock == nil {
			l.held[key] = &namedLock{owner: s, count: 1, freed: make(chan struct{})}
			l.mu.Unlock()
			return true, nil
		}
		if lock.owner == s {
			lock.count++
			l.mu.Unlock()
			return true, nil
		}
		freed := lock.freed
		l.mu.Unlock()
		select {
		case <-freed:
		case <-deadline:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// release drops one hold of s on the lock: 1 when released, 0 when another
// session holds it, nil when nobody does.
func (l *namedLocks) release(s *Session, name string) (interface{}, error) {
	key, err := namedLockKey(name)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	lock := l.held[key]
	switch {
	case lock == nil:
		return nil, nil
	case lock.owner != s:
		return int64(0), nil
	}
	lock.count--
	if lock.count == 0 {
		delete(l.held, key)
		close(lock.freed)
	}
	return int64(1), nil
}

// releaseAll drops every lock of s and returns how many holds it had.
func (l *namedLocks) releaseAll(s *Session) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var n int64
	for key, lock := range l.held {
		if lock.owner == s {
			n += int64(lock.count)
			delete(l.held, key)
			close(lock.freed)
		}
	}
	return n
}

// owner returns the session holding the lock, or nil.
func (l *namedLocks) owner(name string) (*Session, error) {
	key, err := namedLockKey(name)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if lock := l.held[key]; lock != nil {
		return lock.owner, nil
	}
	return nil, nil
}

// ReleaseSessionLocks releases the named locks s holds; servers call it
// when a connection ends or is reset.
func (db *DB) ReleaseSessionLocks(s *Session) {
	if s != nil {
		// The branch's transaction ends with the connection (prepared
		// branches stay, xa.go).
		s.setXABranch(nil)
		db.namedLocks.releaseAll(s)
		if db.tableLocks != nil {
			db.tableLocks.release(s)
		}
		// MySQL drops a session's temporary tables when it ends or is
		// reset (temp_tables.go).
		db.dropSessionTempTables(s)
	}
}

// isNamedLockFunction reports whether name is one of the lock functions.
func isNamedLockFunction(name string) bool {
	switch name {
	case "GET_LOCK", "RELEASE_LOCK", "IS_FREE_LOCK", "IS_USED_LOCK", "RELEASE_ALL_LOCKS", "SLEEP":
		return true
	}
	return false
}

// evalNamedLockFunctions returns stmt with every top-level lock function
// call of its select list replaced by the call's result, or stmt itself
// when it has none. Only a SELECT without FROM is rewritten.
func (db *DB) evalNamedLockFunctions(ctx context.Context, sess *Session, stmt *query.SelectStmt, args []interface{}) (*query.SelectStmt, error) {
	if stmt.From != nil || len(stmt.Joins) > 0 {
		return stmt, nil
	}
	var columns []query.Expression
	for i, col := range stmt.Columns {
		call, _ := col.(*query.FunctionCall)
		alias := ""
		if a, ok := col.(*query.AliasExpr); ok {
			call, _ = a.Expr.(*query.FunctionCall)
			alias = a.Alias
		}
		if call == nil || !isNamedLockFunction(call.Name) {
			// A lock call inside an expression (MediaWiki's job queue:
			// SELECT IF(GET_LOCK('k', 1), UNIX_TIMESTAMP(...), NULL)).
			replaced, changed, err := db.replaceNestedLockCalls(ctx, sess, col, args)
			if err != nil {
				return nil, err
			}
			if changed {
				if columns == nil {
					columns = append([]query.Expression(nil), stmt.Columns...)
				}
				columns[i] = replaced
			}
			continue
		}
		var v interface{}
		if !isPrepareProbe(ctx) { // a prepare only learns the columns
			var err error
			if v, err = db.callNamedLockFunction(ctx, sess, call, args); err != nil {
				return nil, err
			}
		}
		if columns == nil {
			columns = append([]query.Expression(nil), stmt.Columns...)
		}
		if alias == "" {
			alias = namedLockColumnName(call)
		}
		columns[i] = &query.AliasExpr{Expr: query.ValueLiteral(v), Alias: alias}
	}
	if columns == nil {
		return stmt, nil
	}
	rewritten := *stmt
	rewritten.Columns = columns
	return &rewritten, nil
}

// namedLockColumnName is the column name MySQL reports for a call without
// an alias, e.g. GET_LOCK('m', 10).
func namedLockColumnName(call *query.FunctionCall) string {
	parts := make([]string, len(call.Args))
	for i, a := range call.Args {
		switch v := a.(type) {
		case *query.StringLiteral:
			parts[i] = "'" + v.Value + "'"
		case *query.NumberLiteral:
			parts[i] = v.Raw
		default:
			parts[i] = "?"
		}
	}
	return call.Name + "(" + strings.Join(parts, ",") + ")"
}

func (db *DB) callNamedLockFunction(ctx context.Context, sess *Session, call *query.FunctionCall, args []interface{}) (interface{}, error) {
	want := 1
	switch call.Name {
	case "GET_LOCK":
		want = 2
	case "RELEASE_ALL_LOCKS":
		want = 0
	}
	if len(call.Args) != want {
		return nil, fmt.Errorf("incorrect parameter count in the call to native function '%s'", call.Name)
	}
	if call.Name == "RELEASE_ALL_LOCKS" {
		return db.namedLocks.releaseAll(sess), nil
	}
	vals, err := db.evalConstantExpressions(ctx, call.Args, args)
	if err != nil {
		return nil, err
	}
	if call.Name == "SLEEP" {
		// SLEEP(n): 0, or 1 when the query is killed meanwhile (MySQL).
		return sleepSeconds(ctx, vals[0]), nil
	}
	if vals[0] == nil {
		return nil, nil
	}
	name := fmt.Sprint(vals[0])
	switch call.Name {
	case "GET_LOCK":
		if vals[1] == nil {
			return nil, nil
		}
		secs, ok := toFloat64(vals[1])
		if !ok {
			return nil, fmt.Errorf("GET_LOCK: invalid timeout %v", vals[1])
		}
		timeout := time.Duration(-1)
		if secs >= 0 {
			timeout = time.Duration(secs * float64(time.Second))
		}
		got, err := db.namedLocks.acquire(ctx, sess, name, timeout)
		if err != nil {
			return nil, err
		}
		if got {
			return int64(1), nil
		}
		return int64(0), nil
	case "RELEASE_LOCK":
		return db.namedLocks.release(sess, name)
	case "IS_FREE_LOCK":
		owner, err := db.namedLocks.owner(name)
		if err != nil {
			return nil, err
		}
		if owner == nil {
			return int64(1), nil
		}
		return int64(0), nil
	default: // IS_USED_LOCK
		owner, err := db.namedLocks.owner(name)
		if err != nil || owner == nil {
			return nil, err
		}
		if id, ok := owner.variable("@@connection_id"); ok {
			return id, nil
		}
		return int64(1), nil
	}
}

// evalConstantExpressions evaluates expressions that reference no table
// (literals, placeholders, functions of them).
func (db *DB) evalConstantExpressions(ctx context.Context, exprs []query.Expression, args []interface{}) ([]interface{}, error) {
	rows, err := db.query(ctx, "", &query.SelectStmt{Columns: exprs}, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	vals := make([]interface{}, len(exprs))
	if rows.Next() {
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
	}
	return vals, nil
}

func toFloat64(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	case string:
		var f float64
		_, err := fmt.Sscan(strings.TrimSpace(x), &f)
		return f, err == nil
	}
	return 0, false
}

// sleepSeconds sleeps n seconds unless ctx ends first (then 1, else 0).
func sleepSeconds(ctx context.Context, n interface{}) interface{} {
	if n == nil {
		return nil
	}
	secs, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(n)), 64)
	if err != nil || secs <= 0 {
		return int64(0)
	}
	timer := time.NewTimer(time.Duration(secs * float64(time.Second)))
	defer timer.Stop()
	select {
	case <-timer.C:
		return int64(0)
	case <-ctx.Done():
		return int64(1)
	}
}

// replaceNestedLockCalls returns e with the named lock calls inside it
// evaluated (left to right) and replaced by their values.
func (db *DB) replaceNestedLockCalls(ctx context.Context, sess *Session, e query.Expression, args []interface{}) (query.Expression, bool, error) {
	switch x := e.(type) {
	case *query.FunctionCall:
		if isNamedLockFunction(x.Name) {
			var v interface{}
			if !isPrepareProbe(ctx) {
				var err error
				if v, err = db.callNamedLockFunction(ctx, sess, x, args); err != nil {
					return nil, false, err
				}
			}
			return query.ValueLiteral(v), true, nil
		}
		var out []query.Expression
		for i, a := range x.Args {
			r, changed, err := db.replaceNestedLockCalls(ctx, sess, a, args)
			if err != nil {
				return nil, false, err
			}
			if changed {
				if out == nil {
					out = append([]query.Expression(nil), x.Args...)
				}
				out[i] = r
			}
		}
		if out == nil {
			return e, false, nil
		}
		cp := *x
		cp.Args = out
		return &cp, true, nil
	case *query.AliasExpr:
		r, changed, err := db.replaceNestedLockCalls(ctx, sess, x.Expr, args)
		if err != nil || !changed {
			return e, false, err
		}
		return &query.AliasExpr{Expr: r, Alias: x.Alias}, true, nil
	case *query.BinaryExpr:
		l, lc, err := db.replaceNestedLockCalls(ctx, sess, x.Left, args)
		if err != nil {
			return nil, false, err
		}
		r, rc, err := db.replaceNestedLockCalls(ctx, sess, x.Right, args)
		if err != nil {
			return nil, false, err
		}
		if !lc && !rc {
			return e, false, nil
		}
		return &query.BinaryExpr{Left: l, Operator: x.Operator, Right: r}, true, nil
	case *query.UnaryExpr:
		r, changed, err := db.replaceNestedLockCalls(ctx, sess, x.Expr, args)
		if err != nil || !changed {
			return e, false, err
		}
		return &query.UnaryExpr{Operator: x.Operator, Expr: r}, true, nil
	case *query.IsNullExpr:
		// IS_USED_LOCK('k') IS NOT NULL
		r, changed, err := db.replaceNestedLockCalls(ctx, sess, x.Expr, args)
		if err != nil || !changed {
			return e, false, err
		}
		cp := *x
		cp.Expr = r
		return &cp, true, nil
	}
	return e, false, nil
}
