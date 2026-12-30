package binlog

import (
	"bytes"
	"context"
	"crypto/sha1" // #nosec G505 -- MySQL mysql_native_password protocol requires SHA-1.
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"time"
)

// ReplicaClientConfig configures a live MySQL Classic replication pull client.
type ReplicaClientConfig struct {
	Address       string
	Username      string
	Password      string
	ServerID      uint32
	Hostname      string
	ExecutedGTIDs *GTIDSet
	DialTimeout   time.Duration
	// TLSConfig, when non-nil, upgrades the MySQL wire connection via
	// SSLRequest (CLIENT_SSL) before authentication. If the source server
	// does not advertise CLIENT_SSL, PullBinlogGTID fails rather than
	// downgrading to cleartext.
	TLSConfig *tls.Config
}

// PullBinlogGTID connects to a MySQL/CobaltDB primary over TCP, authenticates,
// registers as a replica (COM_REGISTER_REPLICA), issues COM_BINLOG_DUMP_GTID
// with cfg.ExecutedGTIDs, CRC32-verifies every received v4 event, and passes it
// to onEvent until the server sends an EOF packet or ctx is cancelled.
func PullBinlogGTID(ctx context.Context, cfg ReplicaClientConfig, onEvent func(Event) error) error {
	if cfg.Address == "" {
		return fmt.Errorf("replica source address is required")
	}
	if cfg.ServerID == 0 {
		cfg.ServerID = 2
	}
	timeout := cfg.DialTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	dialer := &net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", cfg.Address)
	if err != nil {
		return fmt.Errorf("dial source %s: %w", cfg.Address, err)
	}
	defer func() { _ = conn.Close() }()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	conn, err = mysqlReplicaHandshake(ctx, conn, cfg.Username, cfg.Password, cfg.TLSConfig)
	if err != nil {
		return fmt.Errorf("handshake with %s: %w", cfg.Address, err)
	}

	// COM_REGISTER_REPLICA (0x15)
	regPayload := append([]byte{ComRegisterSlave}, EncodeRegisterReplica(RegisterReplicaRequest{
		ServerID: cfg.ServerID,
		Hostname: cfg.Hostname,
		Username: cfg.Username,
		Password: cfg.Password,
	})...)
	if err := writeMySQLPacket(conn, 0, regPayload); err != nil {
		return fmt.Errorf("send COM_REGISTER_REPLICA: %w", err)
	}
	resp, _, err := readMySQLPacket(conn)
	if err != nil {
		return fmt.Errorf("read COM_REGISTER_REPLICA response: %w", err)
	}
	if len(resp) == 0 || resp[0] == 0xff {
		return fmt.Errorf("COM_REGISTER_REPLICA failed: %s", parseMySQLError(resp))
	}

	// COM_BINLOG_DUMP_GTID (0x1e)
	dumpPayload := append([]byte{ComBinlogDumpGTID}, EncodeBinlogDumpGTID(BinlogDumpGTIDRequest{
		Flags:    0,
		ServerID: cfg.ServerID,
		Position: 4,
		GTIDSet:  cfg.ExecutedGTIDs,
	})...)
	if err := writeMySQLPacket(conn, 0, dumpPayload); err != nil {
		return fmt.Errorf("send COM_BINLOG_DUMP_GTID: %w", err)
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pkt, _, err := readMySQLPacket(conn)
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("read binlog stream packet: %w", err)
		}
		if len(pkt) == 0 {
			continue
		}
		switch pkt[0] {
		case 0xfe: // EOF packet: end of binlog stream
			return nil
		case 0xff: // ERR packet
			return fmt.Errorf("source binlog stream error: %s", parseMySQLError(pkt))
		case 0x00: // OK header byte preceding a raw v4 binlog event
			raw := pkt[1:]
			if len(raw) < EventHeaderLen+ChecksumLen {
				return fmt.Errorf("binlog event packet too short: %d bytes", len(raw))
			}
			payloadEnd := len(raw) - ChecksumLen
			wantCRC := binary.LittleEndian.Uint32(raw[payloadEnd:])
			if crc32.ChecksumIEEE(raw[:payloadEnd]) != wantCRC {
				return fmt.Errorf("binlog event CRC32 mismatch")
			}
			ev := Event{
				Type:    raw[4],
				NextPos: binary.LittleEndian.Uint32(raw[13:17]),
				Raw:     append([]byte(nil), raw...),
			}
			if onEvent != nil {
				if err := onEvent(ev); err != nil {
					return err
				}
			}
		}
	}
}

// SyncFromSource pulls GTID binlog events from cfg.Address and applies them
// through applier, updating applier.ExecutedGTIDs().
func SyncFromSource(ctx context.Context, cfg ReplicaClientConfig, applier *Applier) error {
	if applier == nil {
		return fmt.Errorf("applier is required")
	}
	if cfg.ExecutedGTIDs == nil {
		cfg.ExecutedGTIDs = applier.ExecutedGTIDs()
	}
	return PullBinlogGTID(ctx, cfg, func(ev Event) error {
		return applier.ApplyEvent(ctx, ev)
	})
}

func mysqlReplicaHandshake(ctx context.Context, conn net.Conn, username, password string, tlsCfg *tls.Config) (net.Conn, error) {
	pkt, seq, err := readMySQLPacket(conn)
	if err != nil {
		return conn, err
	}
	if len(pkt) < 15 || pkt[0] == 0xff {
		return conn, fmt.Errorf("invalid server greeting: %s", parseMySQLError(pkt))
	}
	// Skip protocol version (1) + NUL-terminated server version.
	pos := 1
	nul := bytes.IndexByte(pkt[pos:], 0)
	if nul < 0 {
		return conn, fmt.Errorf("malformed greeting: missing version NUL")
	}
	pos += nul + 1 + 4 // connection_id (4)
	if pos+8+1+2+1+2+2+1+10 > len(pkt) {
		return conn, fmt.Errorf("truncated greeting")
	}
	scramble := append([]byte(nil), pkt[pos:pos+8]...)
	pos += 8 + 1 // filler
	serverCapLow := binary.LittleEndian.Uint16(pkt[pos : pos+2])
	pos += 2 // cap low
	pos += 1 // charset
	pos += 2 // status
	pos += 2 // cap high
	authLen := int(pkt[pos])
	pos++
	pos += 10 // reserved
	if authLen > 8 {
		rem := authLen - 8
		if rem > 13 {
			rem = 13
		}
		if pos+rem <= len(pkt) {
			part2 := pkt[pos : pos+rem]
			part2 = bytes.TrimRight(part2, "\x00")
			scramble = append(scramble, part2...)
			pos += rem
		}
	}
	plugin := "mysql_native_password"
	if pos < len(pkt) {
		if end := bytes.IndexByte(pkt[pos:], 0); end >= 0 {
			if p := string(pkt[pos : pos+end]); p != "" {
				plugin = p
			}
		}
	}

	// Client capabilities: CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH
	const (
		mysqlClientSSL uint32 = 0x00000800
		baseClientCaps uint32 = 0x00000200 | 0x00008000 | 0x00080000
	)
	clientCaps := baseClientCaps
	if tlsCfg != nil {
		if serverCapLow&uint16(mysqlClientSSL) == 0 {
			return conn, fmt.Errorf("source server does not support TLS (CLIENT_SSL not advertised)")
		}
		clientCaps |= mysqlClientSSL
		var sslReq bytes.Buffer
		_ = binary.Write(&sslReq, binary.LittleEndian, clientCaps)
		_ = binary.Write(&sslReq, binary.LittleEndian, uint32(16<<20)) // max packet size
		sslReq.WriteByte(45)                                           // utf8mb4
		sslReq.Write(make([]byte, 23))                                 // reserved
		seq++
		if err := writeMySQLPacket(conn, seq, sslReq.Bytes()); err != nil {
			return conn, fmt.Errorf("send SSLRequest: %w", err)
		}
		tlsConn := tls.Client(conn, tlsCfg.Clone())
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return conn, fmt.Errorf("TLS handshake: %w", err)
		}
		conn = tlsConn
	}

	authResp := computeAuthResponse(plugin, password, scramble)
	var resp bytes.Buffer
	_ = binary.Write(&resp, binary.LittleEndian, clientCaps)
	_ = binary.Write(&resp, binary.LittleEndian, uint32(16<<20)) // max packet size
	resp.WriteByte(45)                                           // utf8mb4
	resp.Write(make([]byte, 23))                                 // reserved
	resp.WriteString(username)
	resp.WriteByte(0)
	resp.WriteByte(byte(len(authResp)))
	resp.Write(authResp)
	resp.WriteString(plugin)
	resp.WriteByte(0)

	if err := writeMySQLPacket(conn, seq+1, resp.Bytes()); err != nil {
		return conn, err
	}

	for {
		reply, rseq, err := readMySQLPacket(conn)
		if err != nil {
			return conn, err
		}
		if len(reply) == 0 {
			return conn, fmt.Errorf("empty auth reply")
		}
		switch reply[0] {
		case 0x00:
			return conn, nil
		case 0xff:
			return conn, fmt.Errorf("auth failed: %s", parseMySQLError(reply))
		case 0x01: // caching_sha2_password auth more data
			if len(reply) >= 2 && reply[1] == 0x03 {
				// Fast auth succeeded; next packet is OK.
				continue
			}
			// Full auth requested (0x04): send cleartext password + NUL (loopback/TLS).
			pw := append([]byte(password), 0)
			if err := writeMySQLPacket(conn, rseq+1, pw); err != nil {
				return conn, err
			}
		case 0xfe: // AuthSwitchRequest
			end := bytes.IndexByte(reply[1:], 0)
			if end < 0 {
				return conn, fmt.Errorf("malformed AuthSwitchRequest")
			}
			newPlugin := string(reply[1 : 1+end])
			newScramble := bytes.TrimRight(reply[1+end+1:], "\x00")
			switched := computeAuthResponse(newPlugin, password, newScramble)
			if err := writeMySQLPacket(conn, rseq+1, switched); err != nil {
				return conn, err
			}
		default:
			return conn, fmt.Errorf("unexpected auth packet header 0x%02x", reply[0])
		}
	}
}

func computeAuthResponse(plugin, password string, scramble []byte) []byte {
	if password == "" {
		return nil
	}
	if plugin == "caching_sha2_password" {
		// XOR(SHA256(password), SHA256(SHA256(SHA256(password)), scramble))
		h1 := sha256.Sum256([]byte(password))
		h2 := sha256.Sum256(h1[:])
		h := sha256.New()
		h.Write(h2[:])
		h.Write(scramble)
		h3 := h.Sum(nil)
		out := make([]byte, len(h1))
		for i := range h1 {
			out[i] = h1[i] ^ h3[i]
		}
		return out
	}
	// mysql_native_password: XOR(SHA1(password), SHA1(scramble, SHA1(SHA1(password))))
	h1 := sha1.Sum([]byte(password)) // #nosec G401 -- MySQL protocol requirement.
	h2 := sha1.Sum(h1[:])            // #nosec G401 -- MySQL protocol requirement.
	h := sha1.New()                  // #nosec G401 -- MySQL protocol requirement.
	h.Write(scramble)
	h.Write(h2[:])
	h3 := h.Sum(nil)
	out := make([]byte, len(h1))
	for i := range h1 {
		out[i] = h1[i] ^ h3[i]
	}
	return out
}

const (
	maxReplicaPhysicalPayload = 1<<24 - 1
	maxReplicaMessageBytes    = 256 << 20
)

func writeMySQLPacket(w io.Writer, seq byte, payload []byte) error {
	if len(payload) > maxReplicaMessageBytes {
		return fmt.Errorf("replica message exceeds %d bytes", maxReplicaMessageBytes)
	}
	for {
		n := min(len(payload), maxReplicaPhysicalPayload)
		hdr := [4]byte{byte(n), byte(n >> 8), byte(n >> 16), seq}
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if n > 0 {
			if _, err := w.Write(payload[:n]); err != nil {
				return err
			}
		}
		payload = payload[n:]
		if n < maxReplicaPhysicalPayload {
			return nil
		}
		seq++
	}
}

func readMySQLPacket(r io.Reader) ([]byte, byte, error) {
	var payload []byte
	var seq byte
	first := true
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return nil, seq, err
		}
		if !first && hdr[3] != seq+1 {
			return nil, hdr[3], fmt.Errorf("replica continuation sequence mismatch")
		}
		seq, first = hdr[3], false
		length := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		if length > maxReplicaMessageBytes-len(payload) {
			return nil, seq, fmt.Errorf("replica message exceeds %d bytes", maxReplicaMessageBytes)
		}
		offset := len(payload)
		payload = append(payload, make([]byte, length)...)
		if _, err := io.ReadFull(r, payload[offset:]); err != nil {
			return nil, seq, err
		}
		if length < maxReplicaPhysicalPayload {
			return payload, seq, nil
		}
	}
}

func parseMySQLError(pkt []byte) string {
	if len(pkt) < 3 {
		return "unknown error"
	}
	code := binary.LittleEndian.Uint16(pkt[1:3])
	msgStart := 3
	if len(pkt) >= 9 && pkt[3] == '#' {
		msgStart = 9
	}
	if msgStart > len(pkt) {
		msgStart = len(pkt)
	}
	return fmt.Sprintf("MySQL error %d: %s", code, string(pkt[msgStart:]))
}
