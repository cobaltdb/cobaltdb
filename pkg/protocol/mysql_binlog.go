package protocol

import "github.com/cobaltdb/cobaltdb/pkg/binlog"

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

func (c *MySQLClient) handleRegisterReplica(data []byte) error {
	if _, err := binlog.DecodeRegisterReplica(data); err != nil {
		return c.sendErrorPacket(1047, "Malformed COM_REGISTER_REPLICA")
	}
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleBinlogDumpGTID(data []byte) error {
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
