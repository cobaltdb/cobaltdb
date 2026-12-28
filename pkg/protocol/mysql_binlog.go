package protocol

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// SetBinlogDir configures the directory containing MySQL v4 binlog segments
// and binlog.index served by COM_BINLOG_DUMP_GTID.
func (s *MySQLServer) SetBinlogDir(dir string) {
	if s == nil {
		return
	}
	v := dir
	s.binlogDir.Store(&v)
}

// BinlogDir returns the configured binlog directory, or "" if disabled.
func (s *MySQLServer) BinlogDir() string {
	if s == nil {
		return ""
	}
	if p := s.binlogDir.Load(); p != nil {
		return *p
	}
	return ""
}

// SetBinlogWriter attaches a live binlog.Writer used to record successful DDL
// statements executed over the MySQL protocol.
func (s *MySQLServer) SetBinlogWriter(w *binlog.Writer) {
	if s == nil {
		return
	}
	s.binlogWriter.Store(w)
}

// BinlogWriter returns the attached live binlog.Writer, or nil if disabled.
func (s *MySQLServer) BinlogWriter() *binlog.Writer {
	if s == nil {
		return nil
	}
	return s.binlogWriter.Load()
}

func binlogStatementKind(sql string) (ddl, dml bool) {
	fields := strings.Fields(strings.TrimSpace(sql))
	if len(fields) == 0 {
		return false, false
	}
	switch strings.ToUpper(fields[0]) {
	case "CREATE", "DROP", "ALTER", "TRUNCATE", "RENAME":
		return true, false
	case "INSERT", "UPDATE", "DELETE", "REPLACE":
		return false, true
	default:
		return false, false
	}
}

// recordBinlogStatement records successful DDL and mutating DML statements to
// the attached binlog.Writer as GTID-tagged QUERY_EVENTs. Engine-level
// ROW-format capture (using binlog.Writer.WriteInsertRow/UpdateRow/DeleteRow)
// remains a follow-up slice.
func (c *MySQLClient) recordBinlogStatement(sql string, rowsAffected uint64) {
	if c == nil || c.server == nil {
		return
	}
	bw := c.server.BinlogWriter()
	if bw == nil {
		return
	}
	isDDL, isDML := binlogStatementKind(sql)
	if !isDDL && !(isDML && rowsAffected > 0) {
		return
	}
	_, _ = bw.WriteQuery(c.database, sql, time.Now().UTC())
}

func (c *MySQLClient) logReplicaAudit(action string, err error) {
	if c == nil || c.server == nil || c.server.db == nil {
		return
	}
	clientIP := ""
	if c.conn != nil {
		clientIP = auth.SourceFromAddr(c.conn.RemoteAddr())
	}
	c.server.db.LogAdminEvent(c.username, action, clientIP, err)
}

// requireReplicationAdmin enforces admin/replication privileges when server
// authentication is enabled, returning MySQL error 1227 (42000) otherwise.
func (c *MySQLClient) requireReplicationAdmin(privName, auditAction string) (bool, error) {
	if c == nil || c.server == nil {
		return true, nil
	}
	authenticator, enabled := c.server.authSnapshot()
	if !enabled || authenticator == nil {
		return true, nil
	}
	user, err := authenticator.GetUser(c.username)
	if err == nil && user != nil && user.IsAdmin {
		return true, nil
	}
	c.logReplicaAudit(auditAction, fmt.Errorf("access denied (%s)", privName))
	return false, c.sendErrorPacket(1227, fmt.Sprintf("Access denied; you need (at least one of) the %s privilege(s) for this operation", privName))
}

// handleBinlogShow serves SHOW BINARY LOG STATUS / SHOW MASTER STATUS and
// SHOW BINARY LOGS when a live binlog writer or directory is configured.
func (c *MySQLClient) handleBinlogShow(sql string) (bool, error) {
	if c == nil || c.server == nil {
		return false, nil
	}
	norm := strings.Join(strings.Fields(strings.ToUpper(strings.TrimSuffix(strings.TrimSpace(sql), ";"))), " ")
	switch norm {
	case "FLUSH BINARY LOGS", "FLUSH LOGS":
		bw := c.server.BinlogWriter()
		if bw == nil {
			return false, nil
		}
		if ok, err := c.requireReplicationAdmin("RELOAD", "FLUSH BINARY LOGS"); !ok {
			return true, err
		}
		if err := bw.Rotate(); err != nil {
			c.logReplicaAudit("FLUSH BINARY LOGS", err)
			return true, c.sendErrorPacket(1236, err.Error())
		}
		c.logReplicaAudit("FLUSH BINARY LOGS", nil)
		return true, c.sendOKPacket(0, 0)
	case "SHOW BINARY LOG STATUS", "SHOW MASTER STATUS":
		bw := c.server.BinlogWriter()
		if bw == nil {
			return false, nil
		}
		if ok, err := c.requireReplicationAdmin("REPLICATION CLIENT", "SHOW BINARY LOG STATUS"); !ok {
			return true, err
		}
		cols := []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}
		rows := [][]interface{}{{bw.CurrentFile(), int64(bw.CurrentPosition()), "", "", bw.ExecutedGTIDs()}}
		return true, c.sendResultSetFromRows(engine.NewRows(cols, rows))
	case "SHOW BINARY LOGS", "SHOW MASTER LOGS":
		dir := c.server.BinlogDir()
		if dir == "" {
			return false, nil
		}
		if ok, err := c.requireReplicationAdmin("REPLICATION CLIENT", "SHOW BINARY LOGS"); !ok {
			return true, err
		}
		segs, err := binlog.ListSegments(dir, "")
		if err != nil {
			return true, c.sendErrorPacket(1236, err.Error())
		}
		cols := []string{"Log_name", "File_size", "Encrypted"}
		rows := make([][]interface{}, 0, len(segs))
		for _, s := range segs {
			size := int64(0)
			if info, statErr := os.Stat(filepath.Join(dir, s)); statErr == nil {
				size = info.Size()
			}
			rows = append(rows, []interface{}{s, size, "No"})
		}
		return true, c.sendResultSetFromRows(engine.NewRows(cols, rows))
	default:
		return false, nil
	}
}

func (c *MySQLClient) handleRegisterReplica(data []byte) error {
	if ok, err := c.requireReplicationAdmin("REPLICATION SLAVE", "COM_REGISTER_REPLICA"); !ok {
		return err
	}
	if _, err := binlog.DecodeRegisterReplica(data); err != nil {
		c.logReplicaAudit("COM_REGISTER_REPLICA", err)
		return c.sendErrorPacket(1047, "Malformed COM_REGISTER_REPLICA")
	}
	c.logReplicaAudit("COM_REGISTER_REPLICA", nil)
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleBinlogDumpGTID(data []byte) error {
	if ok, err := c.requireReplicationAdmin("REPLICATION SLAVE", "COM_BINLOG_DUMP_GTID"); !ok {
		return err
	}
	c.logReplicaAudit("COM_BINLOG_DUMP_GTID", nil)
	req, err := binlog.DecodeBinlogDumpGTID(data)
	if err != nil {
		return c.sendErrorPacket(1047, "Malformed COM_BINLOG_DUMP_GTID")
	}
	dir := ""
	if c.server != nil {
		dir = c.server.BinlogDir()
	}
	if dir == "" {
		return c.sendErrorPacket(1236, "Binary log is not enabled on this server")
	}
	seq := byte(1)
	if err := binlog.StreamIndex(dir, "", req.GTIDSet, func(_ string, ev binlog.Event) error {
		pkt := make([]byte, 1+len(ev.Raw))
		pkt[0] = 0x00 // OK header byte preceding each streamed binlog event
		copy(pkt[1:], ev.Raw)
		if err := c.writePacket(pkt, seq); err != nil {
			return err
		}
		seq++
		return nil
	}); err != nil {
		return c.sendErrorPacket(1236, err.Error())
	}
	return c.sendEOFPacket(seq)
}
