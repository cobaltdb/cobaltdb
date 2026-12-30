package protocol

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

type persistedReplicaState struct {
	Configured      bool   `json:"configured"`
	Host            string `json:"host"`
	Port            int    `json:"port"`
	User            string `json:"user"`
	Password        string `json:"password,omitempty"`
	AutoPosition    bool   `json:"auto_position"`
	ServerID        uint32 `json:"server_id"`
	ConnectRetry    int    `json:"connect_retry_sec,omitempty"`
	SourceSSL       bool   `json:"source_ssl,omitempty"`
	SourceSSLCA     string `json:"source_ssl_ca,omitempty"`
	SourceSSLVerify bool   `json:"source_ssl_verify,omitempty"`
	ExecutedGTID    string `json:"executed_gtid_set"`
	Running         bool   `json:"running"`
}

type replicaSQLState struct {
	mu              sync.Mutex
	statePath       string
	configured      bool
	host            string
	port            int
	user            string
	password        string
	autoPosition    bool
	serverID        uint32
	connectRetry    int // max backoff in seconds (default 5)
	sourceSSL       bool
	sourceSSLCA     string
	sourceSSLVerify bool
	executed        *binlog.GTIDSet
	running         bool
	connected       bool
	lastError       string
	cancel          context.CancelFunc
	done            chan struct{}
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

// SetReplicaStatePath configures the file path (e.g. <dataDir>/replica.json)
// where inbound replication configuration and executed GTIDs are persisted
// atomically with 0600 permissions. If an existing state file is found, it is
// loaded immediately, and if replication was running before shutdown, the
// background sync loop is resumed automatically.
func (s *MySQLServer) SetReplicaStatePath(path string) error {
	if s == nil {
		return nil
	}
	r := s.getReplicaState()
	r.mu.Lock()
	r.statePath = path
	r.mu.Unlock()

	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path) // #nosec G304 -- server-configured state path.
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read replica state %s: %w", path, err)
	}
	var ps persistedReplicaState
	if err := json.Unmarshal(data, &ps); err != nil {
		return fmt.Errorf("decode replica state %s: %w", path, err)
	}
	execSet, err := binlog.ParseGTIDSet(ps.ExecutedGTID)
	if err != nil {
		return fmt.Errorf("parse replica state GTIDs: %w", err)
	}
	if ps.Port <= 0 || ps.Port > 65535 {
		ps.Port = 3306
	}
	if ps.ServerID == 0 {
		ps.ServerID = 2
	}

	r.mu.Lock()
	r.configured = ps.Configured
	r.host = ps.Host
	r.port = ps.Port
	r.user = ps.User
	r.password = ps.Password
	r.autoPosition = ps.AutoPosition
	r.serverID = ps.ServerID
	r.connectRetry = ps.ConnectRetry
	r.sourceSSL = ps.SourceSSL
	r.sourceSSLCA = ps.SourceSSLCA
	r.sourceSSLVerify = ps.SourceSSLVerify
	r.executed = execSet
	shouldResume := ps.Running && ps.Configured && ps.Host != "" && s.db != nil
	r.mu.Unlock()

	if shouldResume {
		r.startBackgroundLoop(s.db)
	}
	return nil
}

func (s *MySQLServer) stopReplica() {
	s.mu.Lock()
	r := s.replica
	s.mu.Unlock()
	if r == nil {
		return
	}
	// On server shutdown, stop the goroutine without clearing the persisted
	// "running" flag so a subsequent restart resumes automatically.
	r.stop(false)
}

func (r *replicaSQLState) stop(persistStopped bool) {
	r.mu.Lock()
	cancel := r.cancel
	done := r.done
	r.running = false
	r.connected = false
	r.cancel = nil
	r.done = nil
	if persistStopped {
		_ = r.saveLocked()
	}
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (r *replicaSQLState) saveLocked() error {
	if r.statePath == "" {
		return nil
	}
	ps := persistedReplicaState{
		Configured:      r.configured,
		Host:            r.host,
		Port:            r.port,
		User:            r.user,
		Password:        r.password,
		AutoPosition:    r.autoPosition,
		ServerID:        r.serverID,
		ConnectRetry:    r.connectRetry,
		SourceSSL:       r.sourceSSL,
		SourceSSLCA:     r.sourceSSLCA,
		SourceSSLVerify: r.sourceSSLVerify,
		ExecutedGTID:    r.executed.String(),
		Running:         r.running,
	}
	raw, err := json.MarshalIndent(ps, "", "  ") // #nosec G117 -- the replica state file keeps the source password, as MySQL's connection metadata repository does
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	dir := filepath.Dir(r.statePath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".replica-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, r.statePath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (r *replicaSQLState) removeStateFileLocked() {
	if r.statePath != "" {
		_ = os.Remove(r.statePath)
	}
}

func (r *replicaSQLState) clientConfigLocked() (binlog.ReplicaClientConfig, error) {
	cfg := binlog.ReplicaClientConfig{
		Address:       net.JoinHostPort(r.host, strconv.Itoa(r.port)),
		Username:      r.user,
		Password:      r.password,
		ServerID:      r.serverID,
		ExecutedGTIDs: r.executed,
	}
	if r.sourceSSL {
		tlsCfg := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: r.host,
		}
		if r.sourceSSLCA != "" {
			pemBytes, err := os.ReadFile(r.sourceSSLCA) // #nosec G304 -- operator-configured CA path.
			if err != nil {
				return cfg, fmt.Errorf("read SOURCE_SSL_CA %q: %w", r.sourceSSLCA, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return cfg, fmt.Errorf("parse SOURCE_SSL_CA %q: no valid PEM certificates", r.sourceSSLCA)
			}
			tlsCfg.RootCAs = pool
		} else if !r.sourceSSLVerify {
			// MySQL SOURCE_SSL=1 without SOURCE_SSL_VERIFY_SERVER_CERT=1 or CA
			// encrypts transport without verifying the server certificate.
			tlsCfg.InsecureSkipVerify = true // #nosec G402 -- explicit MySQL SOURCE_SSL=1 without SOURCE_SSL_VERIFY_SERVER_CERT=1.
		}
		cfg.TLSConfig = tlsCfg
	}
	return cfg, nil
}

func (r *replicaSQLState) startBackgroundLoop(db *engine.DB) {
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.running = true
	r.cancel = cancel
	r.done = done
	_ = r.saveLocked()
	r.mu.Unlock()

	go func() {
		defer close(done)
		const baseInterval = 250 * time.Millisecond
		backoff := baseInterval

		syncOnce := func() bool {
			r.mu.Lock()
			prevGTID := r.executed.String()
			pollCfg, cfgErr := r.clientConfigLocked()
			r.mu.Unlock()
			if cfgErr != nil {
				r.mu.Lock()
				r.connected = false
				r.lastError = cfgErr.Error()
				r.mu.Unlock()
				return false
			}

			stepCtx, stepCancel := context.WithTimeout(loopCtx, 5*time.Second)
			nextSet, err := db.SyncFromMySQLSource(stepCtx, pollCfg)
			stepCancel()

			r.mu.Lock()
			if nextSet != nil {
				r.executed = nextSet
			}
			ok := err == nil
			if err != nil && loopCtx.Err() == nil {
				r.connected = false
				r.lastError = err.Error()
			} else if err == nil {
				r.connected = true
				r.lastError = ""
			}
			if r.executed.String() != prevGTID {
				_ = r.saveLocked()
			}
			r.mu.Unlock()
			return ok
		}

		maxBackoff := func() time.Duration {
			r.mu.Lock()
			sec := r.connectRetry
			r.mu.Unlock()
			if sec <= 0 {
				return 5 * time.Second
			}
			return time.Duration(sec) * time.Second
		}

		// Immediate sync on resume/start, then poll with exponential backoff on errors.
		if !syncOnce() {
			backoff = baseInterval * 2
			if capDur := maxBackoff(); backoff > capDur {
				backoff = capDur
			}
		}
		timer := time.NewTimer(backoff)
		defer timer.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-timer.C:
				if syncOnce() {
					backoff = baseInterval
				} else {
					backoff *= 2
					if capDur := maxBackoff(); backoff > capDur {
						backoff = capDur
					}
				}
				timer.Reset(backoff)
			}
		}
	}()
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
		if ok, err := c.requireReplicationAdmin("REPLICATION_SLAVE_ADMIN", "CHANGE REPLICATION SOURCE TO"); !ok {
			return true, err
		}
		return true, c.handleChangeReplicationSource(trimmed)
	case norm == "START REPLICA" || norm == "START SLAVE":
		if ok, err := c.requireReplicationAdmin("REPLICATION_SLAVE_ADMIN", "START REPLICA"); !ok {
			return true, err
		}
		return true, c.handleStartReplica()
	case norm == "STOP REPLICA" || norm == "STOP SLAVE":
		if ok, err := c.requireReplicationAdmin("REPLICATION_SLAVE_ADMIN", "STOP REPLICA"); !ok {
			return true, err
		}
		return true, c.handleStopReplica()
	case norm == "RESET REPLICA" || norm == "RESET SLAVE":
		if ok, err := c.requireReplicationAdmin("REPLICATION_SLAVE_ADMIN", "RESET REPLICA"); !ok {
			return true, err
		}
		return true, c.handleResetReplica(false)
	case norm == "RESET REPLICA ALL" || norm == "RESET SLAVE ALL":
		if ok, err := c.requireReplicationAdmin("REPLICATION_SLAVE_ADMIN", "RESET REPLICA ALL"); !ok {
			return true, err
		}
		return true, c.handleResetReplica(true)
	case norm == "SHOW REPLICA STATUS" || norm == "SHOW SLAVE STATUS":
		if ok, err := c.requireReplicationAdmin("REPLICATION CLIENT", "SHOW REPLICA STATUS"); !ok {
			return true, err
		}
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
		case "SOURCE_CONNECT_RETRY", "MASTER_CONNECT_RETRY":
			sec, serr := strconv.Atoi(v)
			if serr != nil || sec < 0 || sec > 86400 {
				return c.sendErrorPacket(1210, fmt.Sprintf("Invalid SOURCE_CONNECT_RETRY: %q", v))
			}
			r.connectRetry = sec
		case "SOURCE_SSL", "MASTER_SSL":
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "0", "false", "off":
				r.sourceSSL = false
			case "1", "true", "on":
				r.sourceSSL = true
			default:
				return c.sendErrorPacket(1210, fmt.Sprintf("Invalid %s value: %q", k, v))
			}
		case "SOURCE_SSL_CA", "MASTER_SSL_CA":
			r.sourceSSLCA = v
		case "SOURCE_SSL_VERIFY_SERVER_CERT", "MASTER_SSL_VERIFY_SERVER_CERT":
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "0", "false", "off":
				r.sourceSSLVerify = false
			case "1", "true", "on":
				r.sourceSSLVerify = true
			default:
				return c.sendErrorPacket(1210, fmt.Sprintf("Invalid %s value: %q", k, v))
			}
		case "GET_SOURCE_PUBLIC_KEY", "GET_MASTER_PUBLIC_KEY",
			"SOURCE_RETRY_COUNT", "MASTER_RETRY_COUNT":
			// Accepted for compatibility with MySQL 8.4 tooling.
		default:
			return c.sendErrorPacket(1064, fmt.Sprintf("Unsupported CHANGE REPLICATION SOURCE option: %s", k))
		}
	}
	r.lastError = ""
	if err := r.saveLocked(); err != nil {
		c.logReplicaAudit(redactReplicationPassword(sql), err)
		return c.sendErrorPacket(1236, fmt.Sprintf("persist replica state: %v", err))
	}
	c.logReplicaAudit(redactReplicationPassword(sql), nil)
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
	cfg, err := r.clientConfigLocked()
	r.mu.Unlock()
	if err != nil {
		return c.sendErrorPacket(1236, fmt.Sprintf("replica TLS config: %v", err))
	}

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
		_ = r.saveLocked()
		r.mu.Unlock()
		return c.sendErrorPacket(1236, fmt.Sprintf("START REPLICA initial sync failed: %v", syncErr))
	}
	r.lastError = ""
	r.connected = true
	r.mu.Unlock()

	r.startBackgroundLoop(db)
	c.logReplicaAudit("START REPLICA", nil)
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleStopReplica() error {
	r := c.server.getReplicaState()
	r.stop(true)
	c.logReplicaAudit("STOP REPLICA", nil)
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
		r.removeStateFileLocked()
	} else {
		_ = r.saveLocked()
	}
	r.mu.Unlock()
	if all {
		c.logReplicaAudit("RESET REPLICA ALL", nil)
	} else {
		c.logReplicaAudit("RESET REPLICA", nil)
	}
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
		sqlRunning = "Yes"
		if r.connected {
			ioRunning = "Yes"
		} else {
			ioRunning = "Connecting"
		}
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
			quote := val[0]
			val = unescapeSQLQuoted(val[1:len(val)-1], quote)
		}
		out[key] = val
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("CHANGE REPLICATION SOURCE TO requires at least one option")
	}
	return out, nil
}

func unescapeSQLQuoted(s string, quote byte) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			b.WriteByte(s[i])
			continue
		}
		if s[i] == quote && i+1 < len(s) && s[i+1] == quote {
			b.WriteByte(quote)
			i++
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// redactReplicationPassword masks SOURCE_PASSWORD / MASTER_PASSWORD values
// before writing CHANGE REPLICATION SOURCE statements to the audit log.
func redactReplicationPassword(sql string) string {
	upper := strings.ToUpper(sql)
	idx := strings.Index(upper, " TO ")
	if idx < 0 {
		return "CHANGE REPLICATION SOURCE TO <redacted>"
	}
	parts := splitOutsideQuotes(sql[idx+4:], ',')
	redacted := make([]string, 0, len(parts))
	for _, p := range parts {
		k, _, ok := strings.Cut(strings.TrimSpace(p), "=")
		if ok {
			ku := strings.ToUpper(strings.TrimSpace(k))
			if ku == "SOURCE_PASSWORD" || ku == "MASTER_PASSWORD" {
				redacted = append(redacted, strings.TrimSpace(k)+"='***'")
				continue
			}
		}
		redacted = append(redacted, strings.TrimSpace(p))
	}
	return sql[:idx+4] + strings.Join(redacted, ", ")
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
				if i+1 < len(s) && s[i+1] == quote {
					i++ // SQL doubled quote escape ('' or "")
					continue
				}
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
