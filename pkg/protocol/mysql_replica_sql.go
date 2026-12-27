package protocol

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

type replicaSQLState struct {
	mu           sync.Mutex
	configured   bool
	host         string
	port         int
	user         string
	password     string
	autoPosition bool
	serverID     uint32
	executed     *binlog.GTIDSet
	running      bool
	lastError    string
	cancel       context.CancelFunc
	done         chan struct{}
}

func (s *MySQLServer) getReplicaState() *replicaSQLState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.replica == nil {
		s.replica = &replicaSQLState{
			port:     3306,
			serverID: 2,
			executed: binlog.NewGTIDSet(),
		}
	}
	return s.replica
}

func (s *MySQLServer) stopReplica() {
	s.mu.Lock()
	r := s.replica
	s.mu.Unlock()
	if r == nil {
		return
	}
	r.stop()
}

func (r *replicaSQLState) stop() {
	r.mu.Lock()
	cancel := r.cancel
	done := r.done
	r.running = false
	r.cancel = nil
	r.done = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (c *MySQLClient) handleReplicaSQL(sql string) (bool, error) {
	if c == nil || c.server == nil {
		return false, nil
	}
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	upper := strings.ToUpper(trimmed)
	norm := strings.Join(strings.Fields(upper), " ")

	switch {
	case strings.HasPrefix(norm, "CHANGE REPLICATION SOURCE TO "),
		strings.HasPrefix(norm, "CHANGE MASTER TO "):
		return true, c.handleChangeReplicationSource(trimmed)
	case norm == "START REPLICA" || norm == "START SLAVE":
		return true, c.handleStartReplica()
	case norm == "STOP REPLICA" || norm == "STOP SLAVE":
		return true, c.handleStopReplica()
	case norm == "RESET REPLICA" || norm == "RESET SLAVE":
		return true, c.handleResetReplica(false)
	case norm == "RESET REPLICA ALL" || norm == "RESET SLAVE ALL":
		return true, c.handleResetReplica(true)
	case norm == "SHOW REPLICA STATUS" || norm == "SHOW SLAVE STATUS":
		return c.handleShowReplicaStatus()
	default:
		return false, nil
	}
}

func (c *MySQLClient) handleChangeReplicationSource(sql string) error {
	r := c.server.getReplicaState()
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return c.sendErrorPacket(1198, "This operation cannot be performed with a running replica; run STOP REPLICA first")
	}
	r.mu.Unlock()

	upper := strings.ToUpper(sql)
	idx := strings.Index(upper, " TO ")
	if idx < 0 {
		return c.sendErrorPacket(1064, "Malformed CHANGE REPLICATION SOURCE TO statement")
	}
	opts, err := parseReplicationOptions(sql[idx+4:])
	if err != nil {
		return c.sendErrorPacket(1064, err.Error())
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for k, v := range opts {
		switch k {
		case "SOURCE_HOST", "MASTER_HOST":
			r.host = v
			r.configured = v != ""
		case "SOURCE_PORT", "MASTER_PORT":
			p, perr := strconv.Atoi(v)
			if perr != nil || p <= 0 || p > 65535 {
				return c.sendErrorPacket(1210, fmt.Sprintf("Invalid SOURCE_PORT: %q", v))
			}
			r.port = p
		case "SOURCE_USER", "MASTER_USER":
			r.user = v
		case "SOURCE_PASSWORD", "MASTER_PASSWORD":
			r.password = v
		case "SOURCE_AUTO_POSITION", "MASTER_AUTO_POSITION":
			r.autoPosition = v == "1" || strings.EqualFold(v, "TRUE") || strings.EqualFold(v, "ON")
		case "GET_SOURCE_PUBLIC_KEY", "GET_MASTER_PUBLIC_KEY",
			"SOURCE_SSL", "MASTER_SSL", "SOURCE_CONNECT_RETRY", "MASTER_CONNECT_RETRY",
			"SOURCE_RETRY_COUNT", "MASTER_RETRY_COUNT":
			// Accepted for compatibility with MySQL 8.4 tooling.
		default:
			return c.sendErrorPacket(1064, fmt.Sprintf("Unsupported CHANGE REPLICATION SOURCE option: %s", k))
		}
	}
	r.lastError = ""
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleStartReplica() error {
	r := c.server.getReplicaState()
	r.mu.Lock()
	if !r.configured || r.host == "" {
		r.mu.Unlock()
		return c.sendErrorPacket(1200, "The server is not configured as replica; fix in config file or with CHANGE REPLICATION SOURCE TO")
	}
	if r.running {
		r.mu.Unlock()
		return c.sendOKPacket(0, 0)
	}
	cfg := binlog.ReplicaClientConfig{
		Address:       net.JoinHostPort(r.host, strconv.Itoa(r.port)),
		Username:      r.user,
		Password:      r.password,
		ServerID:      r.serverID,
		ExecutedGTIDs: r.executed,
	}
	r.mu.Unlock()

	db := c.engineDB()
	initCtx, initCancel := context.WithTimeout(context.Background(), 5*time.Second)
	execSet, syncErr := db.SyncFromMySQLSource(initCtx, cfg)
	initCancel()

	r.mu.Lock()
	if execSet != nil {
		r.executed = execSet
	}
	if syncErr != nil {
		r.lastError = syncErr.Error()
		r.mu.Unlock()
		return c.sendErrorPacket(1236, fmt.Sprintf("START REPLICA initial sync failed: %v", syncErr))
	}
	r.lastError = ""
	loopCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.running = true
	r.cancel = cancel
	r.done = done
	r.mu.Unlock()

	go func() {
		defer close(done)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				r.mu.Lock()
				pollCfg := binlog.ReplicaClientConfig{
					Address:       net.JoinHostPort(r.host, strconv.Itoa(r.port)),
					Username:      r.user,
					Password:      r.password,
					ServerID:      r.serverID,
					ExecutedGTIDs: r.executed,
				}
				r.mu.Unlock()

				stepCtx, stepCancel := context.WithTimeout(loopCtx, 5*time.Second)
				nextSet, err := db.SyncFromMySQLSource(stepCtx, pollCfg)
				stepCancel()

				r.mu.Lock()
				if nextSet != nil {
					r.executed = nextSet
				}
				if err != nil && loopCtx.Err() == nil {
					r.lastError = err.Error()
				} else if err == nil {
					r.lastError = ""
				}
				r.mu.Unlock()
			}
		}
	}()

	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleStopReplica() error {
	r := c.server.getReplicaState()
	r.stop()
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleResetReplica(all bool) error {
	r := c.server.getReplicaState()
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return c.sendErrorPacket(1198, "This operation cannot be performed with a running replica; run STOP REPLICA first")
	}
	r.executed = binlog.NewGTIDSet()
	r.lastError = ""
	if all {
		r.configured = false
		r.host = ""
		r.port = 3306
		r.user = ""
		r.password = ""
		r.autoPosition = false
	}
	r.mu.Unlock()
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleShowReplicaStatus() (bool, error) {
	r := c.server.getReplicaState()
	r.mu.Lock()
	if !r.configured {
		r.mu.Unlock()
		return false, nil
	}
	ioRunning := "No"
	sqlRunning := "No"
	if r.running {
		ioRunning = "Yes"
		sqlRunning = "Yes"
	}
	autoPos := int64(0)
	if r.autoPosition {
		autoPos = 1
	}
	host := r.host
	user := r.user
	port := int64(r.port)
	execGTID := r.executed.String()
	lastErr := r.lastError
	r.mu.Unlock()

	cols := []string{
		"Source_Host",
		"Source_User",
		"Source_Port",
		"Replica_IO_Running",
		"Replica_SQL_Running",
		"Executed_Gtid_Set",
		"Auto_Position",
		"Last_Error",
	}
	rows := [][]interface{}{{
		host, user, port, ioRunning, sqlRunning, execGTID, autoPos, lastErr,
	}}
	return true, c.sendResultSetFromRows(engine.NewRows(cols, rows))
}

func parseReplicationOptions(body string) (map[string]string, error) {
	out := make(map[string]string)
	for _, part := range splitOutsideQuotes(body, ',') {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("expected KEY = VALUE in %q", part)
		}
		key := strings.ToUpper(strings.TrimSpace(k))
		val := strings.TrimSpace(v)
		if len(val) >= 2 && ((val[0] == '\'' && val[len(val)-1] == '\'') || (val[0] == '"' && val[len(val)-1] == '"')) {
			val = val[1 : len(val)-1]
		}
		out[key] = val
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("CHANGE REPLICATION SOURCE TO requires at least one option")
	}
	return out, nil
}

func splitOutsideQuotes(s string, sep byte) []string {
	var parts []string
	start := 0
	var quote byte
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if quote != 0 {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == quote {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' {
			quote = ch
			continue
		}
		if ch == sep {
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	parts = append(parts, s[start:])
	return parts
}
