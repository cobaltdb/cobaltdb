package protocol

import (
	"fmt"
	"io"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// mysqlClientLocalFiles: the client may send files for LOAD DATA LOCAL.
const mysqlClientLocalFiles = 0x00000080

// maxLoadDataLocalBytes bounds the file a client sends for LOAD DATA LOCAL.
const maxLoadDataLocalBytes = 1 << 30

// handleLoadDataLocal runs LOAD DATA LOCAL INFILE: the server asks the
// client for the file (a 0xFB packet naming it), reads the content
// packets up to an empty one and hands the content to the engine, which
// loads it like any LOAD DATA (pkg/engine/load_data.go).
func (c *MySQLClient) handleLoadDataLocal(sql string, ld *query.LoadDataStmt) error {
	if err := c.authorizeStatement(sql); err != nil {
		return c.sendErrorPacket(mysqlErrAccessDenied, sanitizeMySQLError(err))
	}
	if c.capabilities&mysqlClientLocalFiles == 0 {
		return c.sendErrorPacket(3948, "Loading local data is disabled; this must be enabled on both the client and server sides")
	}
	seq := c.sequence + 1
	c.sequence = seq
	if err := c.writePacket(append([]byte{0xFB}, ld.File...), seq); err != nil {
		return err
	}
	if err := c.flushOutput(); err != nil {
		return err
	}
	var data []byte
	tooLarge := false
	for {
		chunk, err := c.readInfilePacket()
		if err != nil {
			return err
		}
		if len(chunk) == 0 {
			break
		}
		if len(data)+len(chunk) > maxLoadDataLocalBytes {
			tooLarge = true // keep draining to the terminating packet
			continue
		}
		data = append(data, chunk...)
	}
	if tooLarge {
		return c.sendErrorPacket(1153, fmt.Sprintf("LOAD DATA LOCAL file larger than %d bytes", maxLoadDataLocalBytes))
	}
	ctx, cancel := c.queryContext()
	defer cancel()
	result, err := c.engineDB().Exec(engine.WithLoadDataContent(ctx, data), sql)
	if err != nil {
		return c.sendEngineError(err)
	}
	n := uint64(0)
	if result.RowsAffected > 0 {
		n = uint64(result.RowsAffected)
	}
	return c.sendOKPacketInfo(n, 0, fmt.Sprintf("Records: %d  Deleted: 0  Skipped: 0  Warnings: 0", n))
}

// readInfilePacket reads one packet of a LOCAL INFILE transfer (an empty
// packet ends it).
func (c *MySQLClient) readInfilePacket() ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(c.reader, header); err != nil {
		return nil, err
	}
	length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	c.sequence = header[3]
	if length == 0 {
		return nil, nil
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return nil, err
	}
	return payload, nil
}
