package protocol

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// MySQL zlib compressed wire protocol (CLIENT_COMPRESS = 0x00000020).
// Activated immediately after the server sends the initial authentication OK
// packet when both server and client negotiated CLIENT_COMPRESS.
const (
	mysqlClientCompress   = 0x00000020
	mysqlCompressMinBytes = 50
)

// mysqlCompressedReader decodes 7-byte MySQL compressed packets into the inner
// uncompressed MySQL packet byte stream for c.reader.
type mysqlCompressedReader struct {
	raw     *bufio.Reader
	compSeq *byte
	buf     []byte
}

func (r *mysqlCompressedReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.buf) == 0 {
		if err := r.readNextCompressedPacket(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *mysqlCompressedReader) readNextCompressedPacket() error {
	var hdr [7]byte
	if _, err := io.ReadFull(r.raw, hdr[:]); err != nil {
		return err
	}
	compLen := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	seq := hdr[3]
	uncompLen := int(hdr[4]) | int(hdr[5])<<8 | int(hdr[6])<<16
	*r.compSeq = seq

	if compLen <= 0 || compLen > maxMySQLPayloadSize {
		return fmt.Errorf("invalid compressed packet length: %d", compLen)
	}
	if uncompLen > maxMySQLPayloadSize {
		return fmt.Errorf("invalid uncompressed packet length: %d", uncompLen)
	}

	rawPayload := make([]byte, compLen)
	if _, err := io.ReadFull(r.raw, rawPayload); err != nil {
		return err
	}
	if uncompLen == 0 {
		r.buf = rawPayload
		return nil
	}

	zr, err := zlib.NewReader(bytes.NewReader(rawPayload))
	if err != nil {
		return fmt.Errorf("invalid zlib header in compressed packet: %w", err)
	}
	// Cap decompression at uncompLen+1 to prevent zip-bomb memory exhaustion.
	decompressed, readErr := io.ReadAll(io.LimitReader(zr, int64(uncompLen)+1))
	closeErr := zr.Close()
	if readErr != nil {
		return fmt.Errorf("zlib decompression failed: %w", readErr)
	}
	if closeErr != nil && !errors.Is(closeErr, io.EOF) {
		return fmt.Errorf("zlib stream close failed: %w", closeErr)
	}
	if len(decompressed) != uncompLen {
		return fmt.Errorf("zlib decompressed length mismatch: got %d, header declared %d", len(decompressed), uncompLen)
	}
	r.buf = decompressed
	return nil
}

// enableCompression wraps the connection's read/write framing in MySQL's
// CLIENT_COMPRESS 7-byte zlib layer after the authentication OK packet is sent.
func (c *MySQLClient) enableCompression() {
	if c.compressEnabled || c.capabilities&mysqlClientCompress == 0 {
		return
	}
	c.compressEnabled = true
	c.compSeq = 0
	c.reader = bufio.NewReader(&mysqlCompressedReader{
		raw:     c.reader,
		compSeq: &c.compSeq,
	})
}

// writeWireBytes writes raw inner MySQL packet bytes to c.conn, wrapping them in
// MySQL compressed packet frames when CLIENT_COMPRESS is active.
func (c *MySQLClient) writeWireBytes(raw []byte) error {
	if !c.compressEnabled {
		_, err := writeMySQLFull(c.conn, raw)
		return err
	}
	offset := 0
	for offset < len(raw) {
		chunkLen := len(raw) - offset
		if chunkLen > maxMySQLPayloadSize {
			chunkLen = maxMySQLPayloadSize
		}
		chunk := raw[offset : offset+chunkLen]
		offset += chunkLen

		c.compSeq++
		payload := chunk
		uncompLen := 0

		if len(chunk) >= mysqlCompressMinBytes {
			c.compBuf.Reset()
			if c.compWriter == nil {
				c.compWriter = zlib.NewWriter(&c.compBuf)
			} else {
				c.compWriter.Reset(&c.compBuf)
			}
			_, werr := c.compWriter.Write(chunk)
			cerr := c.compWriter.Close()
			if werr == nil && cerr == nil && c.compBuf.Len() < len(chunk) && c.compBuf.Len() <= maxMySQLPayloadSize {
				payload = c.compBuf.Bytes()
				uncompLen = len(chunk)
			}
		}

		var hdr [7]byte
		binary.LittleEndian.PutUint32(hdr[0:4], mysqlPacketLength(len(payload)))
		hdr[3] = c.compSeq
		hdr[4] = byte(uncompLen)
		hdr[5] = byte(uncompLen >> 8)
		hdr[6] = byte(uncompLen >> 16)

		if _, err := writeMySQLFull(c.conn, hdr[:]); err != nil {
			return err
		}
		if _, err := writeMySQLFull(c.conn, payload); err != nil {
			return err
		}
	}
	return nil
}
