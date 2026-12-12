package protocol

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// KILL [QUERY | CONNECTION] id, COM_PROCESS_KILL and SHOW [FULL]
// PROCESSLIST. KILL failed to parse and SHOW PROCESSLIST listed nothing,
// so a runaway query could not be stopped from another connection, and
// clients that cancel a statement with KILL QUERY (Connector/J's query
// timeout and Statement.cancel) got an error instead. Without
// authentication, or for an admin, every connection is visible and may be
// killed; other users see and kill only their own connections, as with
// MySQL's PROCESS and CONNECTION_ADMIN privileges.

// clientActivity is what other connections may read about a connection:
// its user and host, and the statement it is running. The connection's
// own goroutine writes it; KILL and SHOW PROCESSLIST read it.
type clientActivity struct {
	mu     sync.Mutex
	user   string
	host   string
	info   string             // running statement, "" when idle
	since  time.Time          // start of the current statement or idle period
	cancel context.CancelFunc // cancels the running statement
}

func (a *clientActivity) register(user, host string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.user, a.host, a.since = user, host, time.Now()
}

func (a *clientActivity) begin(sql string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.info, a.since = sql, time.Now()
}

func (a *clientActivity) end() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.info, a.since = "", time.Now()
}

func (a *clientActivity) setCancel(cancel context.CancelFunc) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancel = cancel
}

// cancelRunning cancels the running statement, if any.
func (a *clientActivity) cancelRunning() {
	a.mu.Lock()
	cancel := a.cancel
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (a *clientActivity) snapshot() (user, host, info string, since time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.user, a.host, a.info, a.since
}

var (
	killStatement       = regexp.MustCompile(`(?is)^\s*KILL\s+(?:(QUERY|CONNECTION)\s+)?(\d+)\s*;?\s*$`)
	killPrefix          = regexp.MustCompile(`(?is)^\s*KILL\s`)
	processlistStatment = regexp.MustCompile(`(?is)^\s*SHOW\s+(FULL\s+)?PROCESSLIST\s*;?\s*$`)
)

func isKillStatement(sql string) bool { return killPrefix.MatchString(sql) }

// showProcesslist reports whether sql is SHOW [FULL] PROCESSLIST.
func showProcesslist(sql string) (ok, full bool) {
	m := processlistStatment.FindStringSubmatch(sql)
	return m != nil, m != nil && m[1] != ""
}

// handleKill runs KILL [QUERY | CONNECTION] id.
func (c *MySQLClient) handleKill(sql string) error {
	m := killStatement.FindStringSubmatch(sql)
	if m == nil {
		return c.sendErrorPacket(1064, "syntax error: expected KILL [QUERY | CONNECTION] id")
	}
	id, err := strconv.ParseUint(m[2], 10, 32)
	if err != nil {
		return c.sendErrorPacket(1094, fmt.Sprintf("Unknown thread id: %s", m[2]))
	}
	return c.kill(uint32(id), m[1] != "" && (m[1][0] == 'Q' || m[1][0] == 'q'))
}

// kill cancels connection id's running statement (queryOnly) or closes the
// connection.
func (c *MySQLClient) kill(id uint32, queryOnly bool) error {
	c.server.mu.Lock()
	target := c.server.sessions[id]
	c.server.mu.Unlock()
	if target == nil {
		return c.sendErrorPacket(1094, fmt.Sprintf("Unknown thread id: %d", id))
	}
	if !c.seesConnection(target) {
		return c.sendErrorPacket(1095, fmt.Sprintf("You are not owner of thread %d", id))
	}
	if queryOnly {
		target.activity.cancelRunning()
		return c.sendOKPacket(0, 0)
	}
	if target == c {
		_ = c.sendOKPacket(0, 0)
		return io.EOF // the connection loop closes it
	}
	if target.cancel != nil {
		target.cancel() // cancels the running statement too
	}
	_ = target.conn.Close()
	return c.sendOKPacket(0, 0)
}

// seesConnection reports whether this connection's user may list and kill
// target: without authentication everyone may, with it admins and the
// connection's own user.
func (c *MySQLClient) seesConnection(target *MySQLClient) bool {
	authenticator, enabled := c.server.authSnapshot()
	if !enabled {
		return true
	}
	if user, err := authenticator.GetUser(c.username); err == nil && user.IsAdmin {
		return true
	}
	owner, _, _, _ := target.activity.snapshot()
	return owner == c.username
}

// handleProcessInfo answers COM_PROCESS_INFO like SHOW FULL PROCESSLIST.
func (c *MySQLClient) handleProcessInfo() error { return c.processList(true) }

// processList sends the server's connections; without full, statements
// are cut to 100 characters, as in MySQL.
func (c *MySQLClient) processList(full bool) error {
	c.server.mu.Lock()
	targets := make([]*MySQLClient, 0, len(c.server.sessions))
	for _, t := range c.server.sessions {
		targets = append(targets, t)
	}
	c.server.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool { return targets[i].connID < targets[j].connID })

	columns := []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"}
	return c.sendResultSetFromRows(engine.NewRows(columns, c.processRowsFor(targets, full)))
}

// processRows is information_schema.PROCESSLIST for this connection: the
// connections it may see (seesConnection), statements in full.
func (c *MySQLClient) processRows() [][]interface{} {
	c.server.mu.Lock()
	targets := make([]*MySQLClient, 0, len(c.server.sessions))
	for _, t := range c.server.sessions {
		targets = append(targets, t)
	}
	c.server.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool { return targets[i].connID < targets[j].connID })
	return c.processRowsFor(targets, true)
}

func (c *MySQLClient) processRowsFor(targets []*MySQLClient, full bool) [][]interface{} {
	var rows [][]interface{}
	for _, t := range targets {
		if !c.seesConnection(t) {
			continue
		}
		user, host, info, since := t.activity.snapshot()
		command, state := "Sleep", ""
		var infoVal interface{}
		if info != "" {
			if !full && len(info) > 100 {
				info = info[:100]
			}
			command, state, infoVal = "Query", "executing", info
		}
		var db interface{}
		if sess := t.sessionAtom.Load(); sess != nil {
			if name := sess.Database(); name != "" {
				db = name
			}
		}
		rows = append(rows, []interface{}{
			int64(t.connID), user, host, db, command,
			int64(time.Since(since) / time.Second), state, infoVal,
		})
	}
	return rows
}
