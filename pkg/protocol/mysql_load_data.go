package protocol

import (
	"fmt"
	"io"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// mysqlClientLocalFiles: the client may send files for LOAD DATA LOCAL.
const mysqlClientLocalFiles = 0x00000080

// handleLoadDataLocal runs LOAD DATA LOCAL INFILE: the server asks the
// client for the file (a 0xFB packet naming it) and streams the content
// packets, up to an empty one, to the engine, which loads them like any
// LOAD DATA (pkg/engine/load_data.go).
func (c *MySQLClient) handleLoadDataLocal(sql string, ld *query.LoadDataStmt) error {
	if err := c.authorizeStatement(sql); err != nil {
		return c.sendErrorPacket(mysqlErrAccessDenied, sanitizeMySQLError(err))
	}
	if c.capabilities&mysqlClientLocalFiles == 0 || (c.server != nil && c.server.localInfileDisabled.Load()) {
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
	// The file streams to the engine as its packets arrive (a pipe), so
	// neither its size nor memory bounds it; a reader goroutine owns the
	// connection until the terminating empty packet, draining the rest when
	// the statement stops early.
	var maxBytes int64
	if c.server != nil {
		maxBytes = c.server.maxLocalInfileBytes.Load()
	}
	pr, pw := io.Pipe()
	transfer := make(chan error, 1)
	go func() {
		stopped := false
		var totalBytes int64
		for {
			chunk, err := c.readInfilePacket()
			if err != nil {
				pw.CloseWithError(err)
				transfer <- err
				return
			}
			if len(chunk) == 0 {
				_ = pw.Close()
				transfer <- nil
				return
			}
			if !stopped {
				totalBytes += int64(len(chunk))
				if maxBytes > 0 && totalBytes > maxBytes {
					limitErr := fmt.Errorf("LOCAL INFILE size %d exceeds max_local_infile_bytes (%d)", totalBytes, maxBytes)
					pw.CloseWithError(limitErr)
					stopped = true // drain remaining packets cleanly so the connection stays synchronized
					continue
				}
				if _, err := pw.Write(chunk); err != nil {
					stopped = true // the statement stopped reading: drain
				}
			}
		}
	}()
	ctx, cancel := c.queryContext()
	defer cancel()
	var result engine.Result
	err := c.execWithGuard(sql, func() error {
		var eerr error
		result, eerr = c.engineDB().Exec(engine.WithLoadDataReader(ctx, pr), sql)
		return eerr
	})
	_ = pr.Close() // a statement that stopped early: the reader drains
	if terr := <-transfer; terr != nil {
		return terr // the connection broke mid-transfer
	}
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
	if maxPkt := c.server.maxPacket(); maxPkt > 0 && length > maxPkt {
		return nil, fmt.Errorf("LOCAL INFILE packet size %d exceeds max_allowed_packet (%d)", length, maxPkt)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return nil, err
	}
	return payload, nil
}
