package protocol

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/logger"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

const (
	// maxMySQLPayloadSize is the largest value representable by MySQL's 3-byte packet length.
	maxMySQLPayloadSize   = 1<<24 - 1
	maxMySQLLongDataBytes = maxMySQLPayloadSize
	// maxConnLongDataBytes caps the aggregate long-data buffered across all
	// prepared statements on a single connection (defense against a client that
	// streams long data to many parameters/statements without executing them).
	maxConnLongDataBytes  = 256 * 1024 * 1024
	maxMySQLStmtFetchRows = 1024
	// maxMySQLPreparedStmts is MySQL's default max_prepared_stmt_count
	// (a server-wide limit there, per connection here) and
	// maxMySQLPreparedParams the 65,535 placeholders a statement may hold
	// (its count is 2 bytes in the prepare response). Both were 1024:
	// Casdoor's batched INSERT of its built-in data has more parameters.
	maxMySQLPreparedStmts  = 16382
	maxMySQLPreparedParams = 65535
	// defaultMaxAllowedPacket bounds a statement (COM_QUERY, COM_STMT_PREPARE,
	// COM_STMT_EXECUTE) like MySQL's max_allowed_packet, whose MySQL 8
	// default it matches (SetMaxAllowedPacket). It was a fixed 10,000
	// bytes, so a bulk INSERT or a mysqldump import of any size failed.
	defaultMaxAllowedPacket       = 64 << 20
	minMaxAllowedPacket           = 1 << 10
	maxMaxAllowedPacket           = 1 << 30
	maxMySQLHandshakePayloadBytes = 64 * 1024
	maxMySQLCommandPayloadBytes   = 1 * 1024 * 1024
	maxMySQLUsernameBytes         = 256
	maxMySQLIdentifierBytes       = 256
	maxMySQLDatabaseBytes         = 1024
	maxMySQLAuthResponseBytes     = 32 // SHA-256 (caching_sha2_password); native answers are 20
	// A result row is sent as one packet (callers number packets one per
	// row), so a row and each of its values must fit in one.
	maxMySQLResultValueBytes   = maxMySQLPayloadSize - 64
	maxMySQLServerVersionBytes = 128
	defaultMaxMySQLConnections = 1000

	mysqlHandshakeTimeout = 10 * time.Second
	// defaultMySQLWaitTimeout is how long a connection may sit idle between
	// commands: MySQL's wait_timeout default. It was 5 minutes, so pooled
	// connections (Go's database/sql, HikariCP, mysql2 pools keep idle ones)
	// were closed under the application after a quiet period, while
	// @@wait_timeout claimed 28800.
	defaultMySQLWaitTimeout = 8 * time.Hour
	maxMySQLWaitTimeout     = 365 * 24 * time.Hour
	mysqlWriteTimeout       = 30 * time.Second
)

func mysqlByte(v uint64) byte {
	return byte(v) // #nosec G115 - callers pass protocol values already narrowed by branch bounds.
}

func appendUint16LE(dst []byte, v uint16) []byte {
	var buf [2]byte
	binary.LittleEndian.PutUint16(buf[:], v)
	return append(dst, buf[:]...)
}

func appendUint32LE(dst []byte, v uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], v)
	return append(dst, buf[:]...)
}

func quoteMySQLIdentifier(identifier string) (string, error) {
	if identifier == "" || strings.ContainsRune(identifier, 0) {
		return "", fmt.Errorf("identifier must be non-empty and cannot contain NUL")
	}
	if len(identifier) > maxMySQLIdentifierBytes {
		return "", fmt.Errorf("identifier too large")
	}
	// Reject SQL LIKE percent wildcard characters in table identifiers.
	// Underscore '_' is a standard SQL identifier character (e.g. user_profiles).
	if strings.ContainsRune(identifier, '%') {
		return "", fmt.Errorf("identifier cannot contain wildcard characters")
	}
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`, nil
}

func mysqlUint16(n int, name string) (uint16, error) {
	if n < 0 || n > 1<<16-1 {
		return 0, fmt.Errorf("%s exceeds uint16: %d", name, n)
	}
	return uint16(n), nil // #nosec G115 - range checked above.
}

func mysqlPacketLength(n int) uint32 {
	return uint32(n) // #nosec G115 - caller limits n to maxMySQLPayloadSize.
}

// MySQL protocol constants
const (
	// Command types
	MySQLComQuit             byte = 0x01
	MySQLComInitDB           byte = 0x02
	MySQLComQuery            byte = 0x03
	MySQLComFieldList        byte = 0x04
	MySQLComCreateDB         byte = 0x05
	MySQLComDropDB           byte = 0x06
	MySQLComRefresh          byte = 0x07
	MySQLComShutdown         byte = 0x08
	MySQLComStatistics       byte = 0x09
	MySQLComProcessInfo      byte = 0x0a
	MySQLComConnect          byte = 0x0b
	MySQLComProcessKill      byte = 0x0c
	MySQLComDebug            byte = 0x0d
	MySQLComPing             byte = 0x0e
	MySQLComChangeUser       byte = 0x11
	MySQLComRegisterSlave    byte = 0x15
	MySQLComStmtPrepare      byte = 0x16
	MySQLComStmtExecute      byte = 0x17
	MySQLComStmtSendLongData byte = 0x18
	MySQLComStmtClose        byte = 0x19
	MySQLComStmtReset        byte = 0x1a
	MySQLComSetOption        byte = 0x1b
	MySQLComStmtFetch        byte = 0x1c
	MySQLComBinlogDumpGTID   byte = 0x1e
	MySQLComResetConnection  byte = 0x1f

	// Server status flags
	MySQLServerStatusInTrans            uint16 = 0x0001
	MySQLServerStatusAutocommit         uint16 = 0x0002
	MySQLServerStatusMoreResultsExists  uint16 = 0x0008
	MySQLServerStatusNoGoodIndexUsed    uint16 = 0x0010
	MySQLServerStatusNoIndexUsed        uint16 = 0x0020
	MySQLServerStatusCursorExists       uint16 = 0x0040
	MySQLServerStatusLastRowSent        uint16 = 0x0080
	MySQLServerStatusDBDropped          uint16 = 0x0100
	MySQLServerStatusNoBackslashEscapes uint16 = 0x0200
	MySQLServerStatusMetadataChanged    uint16 = 0x0400

	// Field types
	MySQLTypeDecimal    byte = 0x00
	MySQLTypeTiny       byte = 0x01
	MySQLTypeShort      byte = 0x02
	MySQLTypeLong       byte = 0x03
	MySQLTypeFloat      byte = 0x04
	MySQLTypeDouble     byte = 0x05
	MySQLTypeNull       byte = 0x06
	MySQLTypeTimestamp  byte = 0x07
	MySQLTypeLongLong   byte = 0x08
	MySQLTypeInt24      byte = 0x09
	MySQLTypeDate       byte = 0x0a
	MySQLTypeTime       byte = 0x0b
	MySQLTypeDateTime   byte = 0x0c
	MySQLTypeYear       byte = 0x0d
	MySQLTypeNewDate    byte = 0x0e
	MySQLTypeVarchar    byte = 0x0f
	MySQLTypeBit        byte = 0x10
	MySQLTypeJSON       byte = 0xf5
	MySQLTypeNewDecimal byte = 0xf6
	MySQLTypeEnum       byte = 0xf7
	MySQLTypeSet        byte = 0xf8
	MySQLTypeTinyBlob   byte = 0xf9
	MySQLTypeMediumBlob byte = 0xfa
	MySQLTypeLongBlob   byte = 0xfb
	MySQLTypeBlob       byte = 0xfc
	MySQLTypeVarString  byte = 0xfd
	MySQLTypeString     byte = 0xfe
	MySQLTypeGeometry   byte = 0xff
)

const (
	// mysqlCharsetUTF8GeneralCI is the character set of text result
	// columns: utf8mb4_general_ci (45). It was utf8_general_ci (33,
	// three bytes a character), so clients worked out column widths from
	// lengths in thirds (Connector/J: VARCHAR(80) had precision 21845).
	mysqlCharsetUTF8GeneralCI uint16 = 45
	mysqlCharsetBinary        uint16 = 63

	mysqlColumnFlagNotNull       uint16 = 0x0001
	mysqlColumnFlagPriKey        uint16 = 0x0002
	mysqlColumnFlagUniqueKey     uint16 = 0x0004
	mysqlColumnFlagMultipleKey   uint16 = 0x0008
	mysqlColumnFlagBlob          uint16 = 0x0010
	mysqlColumnFlagUnsigned      uint16 = 0x0020
	mysqlColumnFlagZerofill      uint16 = 0x0040
	mysqlColumnFlagBinary        uint16 = 0x0080
	mysqlColumnFlagEnum          uint16 = 0x0100
	mysqlColumnFlagAutoIncrement uint16 = 0x0200
	mysqlColumnFlagSet           uint16 = 0x0800
	mysqlColumnFlagNoDefault     uint16 = 0x1000
	mysqlColumnFlagPartKey       uint16 = 0x4000
)

var ErrMySQLServerClosed = errors.New("mysql server is closed")

type mysqlColumnDefinition struct {
	schema   string // the database of a column read from a table
	name     string
	orgName  string
	table    string
	orgTable string
	charset  uint16
	length   uint32
	typ      byte
	flags    uint16
	decimals byte
	zerofill int // ZEROFILL: text results pad values to this width (formatZerofill)
}

// AdmissionController rejects non-critical work before command execution.
// The server package's production load shedder implements this interface.
type AdmissionController interface {
	Admit(critical bool) error
}

// StatementGuard optionally wraps SQL execution with resilience controls such
// as circuit breakers (implemented by server.ProductionServer).
type StatementGuard interface {
	GuardStatement(sql string, fn func() error) error
}

type mysqlColumnTypeHintProvider interface {
	ColumnTypeHints() []string
}

// mysqlWireTypeHintProvider gives hints carrying MySQL's display lengths
// of integer expressions (engine.Rows.ColumnWireTypeHints).
type mysqlWireTypeHintProvider interface {
	ColumnWireTypeHints() []string
}

// wireTypeHints is rows' hints with their display lengths when it has them.
func wireTypeHints(rows mysqlColumnTypeHintProvider) []string {
	if w, ok := rows.(mysqlWireTypeHintProvider); ok {
		return w.ColumnWireTypeHints()
	}
	return rows.ColumnTypeHints()
}

// MySQLServer implements a MySQL-compatible server
type MySQLServer struct {
	// databases is the database set in multi-database mode (nil: one
	// database, db; mysql_databases.go).
	databases           *Databases
	db                  *engine.DB
	listener            net.Listener
	version             string
	mu                  sync.Mutex
	clients             map[uint32]net.Conn
	sessions            map[uint32]*MySQLClient // for KILL and SHOW PROCESSLIST
	maxAllowedPacket    atomic.Int64            // 0: defaultMaxAllowedPacket
	waitTimeout         atomic.Int64            // nanoseconds; 0: defaultMySQLWaitTimeout
	localInfileDisabled atomic.Bool             // true when SetLocalInfileEnabled(false)
	maxLocalInfileBytes atomic.Int64            // >0 caps total LOAD DATA LOCAL INFILE stream bytes
	binlogDir           atomic.Pointer[string]  // optional MySQL v4 binlog directory (SetBinlogDir)
	binlogWriter        atomic.Pointer[binlog.Writer]
	replica             *replicaSQLState // optional inbound MySQL replica state (mysql_replica_sql.go)
	nextID              uint32
	auth                *auth.Authenticator
	maxConnections      int
	allowCleartextAuth  bool
	// tlsConfig enables TLS (CLIENT_SSL); requireTLS refuses clients that do
	// not upgrade (MySQL's require_secure_transport).
	tlsConfig  *tls.Config
	requireTLS bool
	// authPlugin is the authentication plugin announced in the handshake
	// (SetAuthPlugin); "" means caching_sha2_password (MySQL 8.4 default, #20).
	authPlugin string
	admission  AdmissionController
	guard      StatementGuard
	wg         sync.WaitGroup
	stopChan   chan struct{}
	closed     bool

	lastPanic atomic.Value

	// Status counters (SHOW STATUS; mysql_status.go).
	connections     atomic.Int64
	abortedConnects atomic.Int64
	// abortedClients counts authenticated connections that ended without
	// COM_QUIT (dropped, timed out, killed): MySQL's Aborted_clients,
	// which monitoring reads to spot applications leaking connections.
	abortedClients atomic.Int64
	// bytesReceived and bytesSent count the protocol's traffic
	// (countingConn), for Bytes_received / Bytes_sent.
	bytesReceived, bytesSent atomic.Int64
	maxUsed                  atomic.Int64
	removeStatus             func()
}

// MySQLPanicRecovery describes the last recovered client-handler panic.
type MySQLPanicRecovery struct {
	ConnID    uint32
	Value     interface{}
	Stack     string
	Timestamp time.Time
}

// NewMySQLServer creates a new MySQL-compatible server
func NewMySQLServer(db *engine.DB, version string) *MySQLServer {
	s := &MySQLServer{
		db:             db,
		version:        sanitizeMySQLServerVersion(version),
		clients:        make(map[uint32]net.Conn),
		sessions:       make(map[uint32]*MySQLClient),
		maxConnections: defaultMaxMySQLConnections,
		stopChan:       make(chan struct{}),
	}
	if db != nil {
		s.removeStatus = db.AddStatusSource(s.statusVariables)
	}
	return s
}

func sanitizeMySQLServerVersion(version string) string {
	if version == "" {
		return catalog.MySQLServerVersion
	}
	if len(version) > maxMySQLServerVersionBytes {
		version = version[:maxMySQLServerVersionBytes]
	}
	if strings.IndexFunc(version, func(r rune) bool {
		return r < 0x20 || r == 0x7f
	}) == -1 {
		return version
	}

	var b strings.Builder
	b.Grow(len(version))
	for _, r := range version {
		if r < 0x20 || r == 0x7f {
			b.WriteByte('?')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// SetMaxAllowedPacket sets the largest statement a client may send, in
// bytes (MySQL's max_allowed_packet; default 64 MiB, at least 1 KiB and at
// most 1 GiB). A larger command gets error 1153 and the connection is
// closed, as in MySQL.
func (s *MySQLServer) SetMaxAllowedPacket(n int) error {
	if n < minMaxAllowedPacket || n > maxMaxAllowedPacket {
		return fmt.Errorf("max_allowed_packet must be between %d and %d bytes, got %d", minMaxAllowedPacket, maxMaxAllowedPacket, n)
	}
	s.maxAllowedPacket.Store(int64(n))
	return nil
}

// SetWaitTimeout sets how long a connection may stay idle between commands
// before the server closes it (MySQL's wait_timeout; default 8 hours,
// between 1 second and 365 days).
func (s *MySQLServer) SetWaitTimeout(d time.Duration) error {
	if d < time.Second || d > maxMySQLWaitTimeout {
		return fmt.Errorf("wait_timeout must be between 1s and %s, got %s", maxMySQLWaitTimeout, d)
	}
	s.waitTimeout.Store(int64(d))
	return nil
}

// idleTimeout returns the wait_timeout in effect.
func (s *MySQLServer) idleTimeout() time.Duration {
	if s != nil {
		if d := s.waitTimeout.Load(); d > 0 {
			return time.Duration(d)
		}
	}
	return defaultMySQLWaitTimeout
}

// maxPacket returns the max_allowed_packet in effect.
func (s *MySQLServer) maxPacket() int {
	if s == nil {
		return defaultMaxAllowedPacket
	}
	if n := s.maxAllowedPacket.Load(); n > 0 {
		return int(n)
	}
	return defaultMaxAllowedPacket
}

// SetLocalInfileEnabled controls whether clients may run LOAD DATA LOCAL INFILE
// (MySQL's local_infile server-side switch). Enabled by default for compatibility;
// operators can set false to refuse all LOCAL INFILE transfers with error 3948.
func (s *MySQLServer) SetLocalInfileEnabled(enabled bool) {
	if s == nil {
		return
	}
	s.localInfileDisabled.Store(!enabled)
}

// SetMaxLocalInfileBytes bounds the total payload bytes accepted in a single
// LOAD DATA LOCAL INFILE stream; limit <= 0 leaves streaming uncapped.
func (s *MySQLServer) SetMaxLocalInfileBytes(limit int64) {
	if s == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	s.maxLocalInfileBytes.Store(limit)
}

// SetAuthenticator sets the authenticator for the MySQL server.
// When set and enabled, connections must provide valid credentials.
// If not set or not enabled, all connections are accepted (backward compatible).
func (s *MySQLServer) SetAuthenticator(a *auth.Authenticator) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.auth = a
	if s.db != nil && a != nil {
		// mysql.user lists the authenticator's accounts.
		s.db.SetAccountLister(a.ListUsers)
		s.db.SetPrivilegeLister(func() []catalog.PrivilegeGrant { return privilegeGrants(a) })
	}
}

// SetAdmissionController configures shared production overload admission.
// If controller also implements StatementGuard (e.g. server.ProductionServer),
// it is automatically wired as the statement circuit-breaker guard too.
func (s *MySQLServer) SetAdmissionController(controller AdmissionController) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.admission = controller
	if g, ok := controller.(StatementGuard); ok {
		s.guard = g
	}
}

// SetStatementGuard configures an explicit statement guard (e.g. circuit breaker).
func (s *MySQLServer) SetStatementGuard(guard StatementGuard) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.guard = guard
}

func (c *MySQLClient) statementGuard() StatementGuard {
	if c.server == nil {
		return nil
	}
	c.server.mu.Lock()
	g := c.server.guard
	c.server.mu.Unlock()
	return g
}

func (c *MySQLClient) execWithGuard(sql string, fn func() error) error {
	if g := c.statementGuard(); g != nil {
		return g.GuardStatement(sql, fn)
	}
	return fn()
}

// SetAllowCleartextAuth allows authenticated MySQL listeners on non-loopback
// addresses. MySQL native password authentication is not transport encrypted,
// so this should only be used for development or trusted private networks.
// SetMaxConnections bounds concurrent MySQL connections; n <= 0 keeps the
// default.
func (s *MySQLServer) SetMaxConnections(n int) {
	if n <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxConnections = n
}

func (s *MySQLServer) SetAllowCleartextAuth(allow bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.allowCleartextAuth = allow
}

// SetTLSConfig enables TLS on the MySQL protocol: the server advertises
// CLIENT_SSL and upgrades clients that send an SSL request. With require
// set, a client that does not upgrade is refused before authentication.
// A nil config disables TLS.
func (s *MySQLServer) SetTLSConfig(config *tls.Config, require bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tlsConfig = config
	s.requireTLS = require && config != nil
}

// SetAuthPlugin sets the authentication plugin the handshake announces:
// caching_sha2_password (the default, MySQL 8.4 #20) or mysql_native_password.
// A client may answer with either; one asking for another plugin is switched
// to the announced one.
func (s *MySQLServer) SetAuthPlugin(name string) error {
	switch name {
	case "", mysqlNativePassword, mysqlCachingSHA2Password:
	default:
		return fmt.Errorf("unsupported MySQL authentication plugin %q", name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.authPlugin = name
	return nil
}

func (s *MySQLServer) announcedAuthPlugin() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.authPlugin == "" {
		return mysqlCachingSHA2Password
	}
	return s.authPlugin
}

func (s *MySQLServer) tlsSnapshot() (*tls.Config, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tlsConfig, s.requireTLS
}

func (s *MySQLServer) listenerAddr() net.Addr {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// LastPanicRecovery returns the latest recovered client-handler panic, if any.
func (s *MySQLServer) LastPanicRecovery() *MySQLPanicRecovery {
	if s == nil {
		return nil
	}
	recovery, _ := s.lastPanic.Load().(*MySQLPanicRecovery)
	return recovery
}

func (s *MySQLServer) recordPanic(connID uint32, value interface{}) {
	if s == nil {
		return
	}
	s.lastPanic.Store(&MySQLPanicRecovery{
		ConnID:    connID,
		Value:     value,
		Stack:     string(debug.Stack()),
		Timestamp: time.Now().UTC(),
	})
}

// Listen starts listening for MySQL connections
func (s *MySQLServer) Listen(address string) error {
	authEnabled, allowCleartextAuth := s.authTransportConfig()
	if _, requireTLS := s.tlsSnapshot(); requireTLS {
		// Every client authenticates over TLS.
		allowCleartextAuth = true
	}
	if err := validateMySQLAuthTransport(address, authEnabled, allowCleartextAuth); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		if closeErr := listener.Close(); closeErr != nil && !isBenignMySQLNetworkCloseError(closeErr) {
			return fmt.Errorf("%w: listener close failed: %v", ErrMySQLServerClosed, closeErr)
		}
		return ErrMySQLServerClosed
	}
	if s.listener != nil {
		s.mu.Unlock()
		if closeErr := listener.Close(); closeErr != nil && !isBenignMySQLNetworkCloseError(closeErr) {
			return fmt.Errorf("MySQL server is already listening: close duplicate listener: %w", closeErr)
		}
		return fmt.Errorf("MySQL server is already listening")
	}
	s.listener = listener
	s.mu.Unlock()

	go s.acceptLoop()
	return nil
}

func (s *MySQLServer) authTransportConfig() (bool, bool) {
	if s == nil {
		return false, false
	}
	s.mu.Lock()
	authenticator := s.auth
	allowCleartextAuth := s.allowCleartextAuth
	s.mu.Unlock()
	return authenticator != nil && authenticator.IsEnabled(), allowCleartextAuth
}

func (s *MySQLServer) authSnapshot() (*auth.Authenticator, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	authenticator := s.auth
	s.mu.Unlock()
	if authenticator == nil || !authenticator.IsEnabled() {
		return authenticator, false
	}
	return authenticator, true
}

func validateMySQLAuthTransport(address string, authEnabled, allowCleartextAuth bool) error {
	if !authEnabled || allowCleartextAuth || isLoopbackMySQLListenAddress(address) {
		return nil
	}
	return fmt.Errorf("MySQL authentication on non-loopback address %q is cleartext; require TLS (SetTLSConfig), bind to loopback or call SetAllowCleartextAuth(true) for development", address)
}

func isLoopbackMySQLListenAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "" || host == "0.0.0.0" || host == "::" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Addr returns the listener address (useful for tests)
func (s *MySQLServer) Addr() net.Addr {
	s.mu.Lock()
	listener := s.listener
	s.mu.Unlock()
	if listener != nil {
		return listener.Addr()
	}
	return nil
}

// Close stops the MySQL server and all client connections
func (s *MySQLServer) Close() error {
	s.stopReplica()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.removeStatus != nil {
		s.removeStatus()
	}
	// Signal accept loop to stop
	close(s.stopChan)

	// Cancel the statements still running (a drain that timed out), so
	// their handlers return instead of holding wg.Wait below.
	for _, client := range s.sessions {
		client.activity.cancelRunning()
		if client.cancel != nil {
			client.cancel()
		}
	}

	// Close all active client connections
	var closeErrs []error
	for id, conn := range s.clients {
		if err := conn.Close(); err != nil && !isBenignMySQLNetworkCloseError(err) {
			closeErrs = append(closeErrs, fmt.Errorf("close client %d: %w", id, err))
		}
		delete(s.clients, id)
	}
	s.mu.Unlock()

	// Wait for all client handlers to finish
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !isBenignMySQLNetworkCloseError(err) {
			closeErrs = append(closeErrs, fmt.Errorf("close listener: %w", err))
		}
	}
	s.wg.Wait()
	return errors.Join(closeErrs...)
}

func isBenignMySQLNetworkCloseError(err error) bool {
	return errors.Is(err, net.ErrClosed) || strings.Contains(err.Error(), "use of closed network connection")
}

// acceptLoop accepts incoming connections.
//
// Register the loop itself in s.wg *before* accepting any connections. This
// gives Close()'s s.wg.Wait() a non-zero counter to synchronize against, so
// later s.wg.Add(1) calls for per-connection handlers can't race with Wait
// (the classic "positive-delta-while-zero-concurrent-with-Wait" WaitGroup
// race). If we're already closed, return without touching wg.
func (s *MySQLServer) acceptLoop() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	listener := s.listener
	stopChan := s.stopChan
	s.wg.Add(1)
	s.mu.Unlock()
	defer s.wg.Done()

	if listener == nil {
		return
	}
	// Accept errors can be transient (e.g. EMFILE/ENFILE when the process is
	// out of file descriptors). Returning on the first error would permanently
	// stop accepting new connections while the server appears healthy, so
	// transient errors are retried with a small exponential backoff. The loop
	// only exits on shutdown (stopChan) or when the listener is closed.
	const (
		acceptBackoffInitial = 5 * time.Millisecond
		acceptBackoffMax     = 1 * time.Second
	)
	var backoff time.Duration
	for {
		select {
		case <-stopChan:
			return
		default:
		}
		conn, err := listener.Accept()
		if err != nil {
			select {
			case <-stopChan:
				return
			default:
			}
			if isBenignMySQLNetworkCloseError(err) {
				// Listener closed out from under us: shutting down.
				return
			}
			if backoff == 0 {
				backoff = acceptBackoffInitial
			} else {
				backoff *= 2
				if backoff > acceptBackoffMax {
					backoff = acceptBackoffMax
				}
			}
			timer := time.NewTimer(backoff)
			select {
			case <-stopChan:
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}
		backoff = 0

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.handleConnection(c)
		}(conn)
	}
}

// handleConnection handles a MySQL client connection
func (s *MySQLServer) handleConnection(conn net.Conn) {
	conn = &countingConn{Conn: conn, received: &s.bytesReceived, sent: &s.bytesSent}
	// Register connection
	s.mu.Lock()
	if s.maxConnections <= 0 {
		s.maxConnections = defaultMaxMySQLConnections
	}
	if len(s.clients) >= s.maxConnections {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	s.nextID++
	connID := s.nextID
	s.clients[connID] = conn
	if n := int64(len(s.clients)); n > s.maxUsed.Load() {
		s.maxUsed.Store(n)
	}
	s.mu.Unlock()
	s.connections.Add(1)

	var client *MySQLClient

	defer func() {
		if r := recover(); r != nil {
			s.recordPanic(connID, r)
		}
		// Roll back any transaction the client left open (it must run on this
		// connection's goroutine, where the txn state lives). Otherwise a client
		// that BEGINs and drops leaks locks and pins MVCC pruning.
		if client != nil {
			for _, db := range client.connectionDBs() {
				db.AbortConnTransaction()
				db.ReleaseSessionLocks(client.session)
			}
		} else if s.db != nil {
			s.db.AbortConnTransaction()
		}
		if client != nil && client.cancel != nil {
			client.cancel()
		}
		if conn != nil {
			_ = conn.Close()
		}
		s.mu.Lock()
		delete(s.clients, connID)
		delete(s.sessions, connID)
		s.mu.Unlock()
	}()

	client = &MySQLClient{
		conn:        conn,
		reader:      bufio.NewReader(conn),
		server:      s,
		connID:      connID,
		connectTime: time.Now(),
	}
	client.ctx, client.cancel = context.WithCancel(context.Background())
	client.resetSession()

	// Send handshake
	if err := client.sendHandshake(); err != nil {
		s.abortedConnects.Add(1)
		return
	}

	// Read handshake response
	if err := conn.SetReadDeadline(time.Now().Add(mysqlHandshakeTimeout)); err != nil {
		s.abortedConnects.Add(1)
		return
	}
	if err := client.readHandshakeResponse(); err != nil {
		s.abortedConnects.Add(1)
		return
	}

	// Authenticate through the shared policy path so MySQL challenge failures
	// contribute to the same brute-force lockout used by password logins.
	if authenticator, enabled := s.authSnapshot(); enabled {
		if err := client.authenticate(authenticator, auth.SourceFromAddr(conn.RemoteAddr())); err != nil {
			s.abortedConnects.Add(1)
			if sendErr := client.sendErrorPacket(1045, fmt.Sprintf("Access denied for user '%s'", client.username)); sendErr != nil {
				logger.GetGlobalLogger().Errorf("failed to send auth error to client: %v", sendErr)
			}
			return
		}
	}

	if err := client.selectDatabase(client.database); err != nil {
		// MySQL refuses a connection to an unknown database (1049).
		_ = client.sendSelectError(err)
		return
	}
	client.setSessionUser()

	// Send OK packet (clear connect-time schema tracking; MySQL emits session
	// tracking only on post-auth state transitions).
	client.clearSessionTrack()
	if err := client.sendOKPacket(0, 0); err != nil {
		return
	}
	// Enable CLIENT_COMPRESS zlib framing immediately after auth OK, per MySQL wire spec.
	client.enableCompression()

	// Authenticated: KILL and SHOW PROCESSLIST may now see the connection.
	client.activity.register(client.username, conn.RemoteAddr().String())
	s.mu.Lock()
	if s.sessions == nil {
		s.sessions = make(map[uint32]*MySQLClient)
	}
	s.sessions[connID] = client
	s.mu.Unlock()

	// Handle commands
	for {
		if err := client.handleCommand(); err != nil {
			if !client.quit {
				s.abortedClients.Add(1)
			}
			return
		}
	}
}

// MySQLClient represents a MySQL client connection
type MySQLClient struct {
	// prepCache keeps what COM_STMT_PREPARE worked out for a statement
	// text (prepare_cache.go): drivers prepare, execute and close the same
	// text on every call.
	prepCache    map[string]*prepCacheEntry
	conn         net.Conn
	reader       *bufio.Reader
	batchWrites  bool   // collect response packets in out (handleCommand)
	out          []byte // response packets not yet written
	server       *MySQLServer
	connID       uint32
	ctx          context.Context
	cancel       context.CancelFunc
	activity     clientActivity      // the running statement, for KILL QUERY and SHOW PROCESSLIST
	db           *engine.DB          // the selected database in multi-database mode (engineDB)
	usedDBs      map[*engine.DB]bool // databases the connection used (cleanup)
	drain        drainState          // inside a command (MySQLServer.Drain)
	capabilities uint32              // capability flags the client sent
	moreResults  bool                // more results of a multi-statement query follow
	errorSent    bool                // the last statement was answered with an error
	quit         bool                // the client sent COM_QUIT, or the server is shutting down
	username     string
	database     string
	session      *engine.Session
	sessionAtom  atomic.Pointer[engine.Session] // race-free view of session for SHOW PROCESSLIST
	// handshakeCharset is the character set the client connected with
	// (mysql_charset.go); COM_RESET_CONNECTION returns to it.
	handshakeCharset string
	// handshakeCollation names the handshake's collation: the session's
	// collation_connection (collationNameForID).
	handshakeCollation string
	baseCtx            context.Context               // ctx without the session
	authResponse       []byte                        // raw auth response from client handshake
	clientPlugin       string                        // auth plugin the client answered with ("" if not sent)
	connectAttrsAtom   atomic.Pointer[[]connectAttr] // race-free view of CLIENT_CONNECT_ATTRS
	sessionTrack       trackedSessionState           // pending CLIENT_SESSION_TRACK changes for next OK packet
	compressEnabled    bool                          // CLIENT_COMPRESS zlib packet framing active
	compSeq            byte                          // compressed packet sequence counter
	compWriter         *zlib.Writer                  // reusable zlib writer for compressed responses
	compBuf            bytes.Buffer                  // reusable scratch buffer for compressed responses
	scramble           []byte                        // 20-byte random challenge sent in handshake (FIX-004)
	sequence           byte                          // packet sequence number for proper protocol flow
	connectTime        time.Time
	stmts              map[uint32]*preparedStmt
	nextStmtID         uint32
	// longDataTotal is the running total of bytes buffered via
	// COM_STMT_SEND_LONG_DATA across all prepared statements on this
	// connection. It bounds aggregate memory: the per-parameter cap alone
	// (maxMySQLLongDataBytes) would otherwise let a client buffer
	// params*stmts*16MB before any EXECUTE/RESET/CLOSE frees it.
	longDataTotal int
}

// sendHandshake sends the initial handshake packet
func (c *MySQLClient) sendHandshake() error {
	// Protocol version (1 byte)
	// Server version (null-terminated string)
	// Connection ID (4 bytes)
	// Auth plugin data part 1 (8 bytes)
	// Filler (1 byte)
	// Capability flags lower 2 bytes (2 bytes)
	// Character set (1 byte)
	// Status flags (2 bytes)
	// Capability flags upper 2 bytes (2 bytes)
	// Auth plugin data length (1 byte)
	// Reserved (10 bytes)
	// Auth plugin data part 2 (minimum 12 bytes)
	// Auth plugin name (null-terminated string)

	// Generate 20-byte random scramble for challenge-response auth (FIX-004)
	c.scramble = make([]byte, 20)
	if _, err := rand.Read(c.scramble); err != nil {
		return fmt.Errorf("failed to generate auth scramble: %w", err)
	}
	mysqlSaltBytes(c.scramble)

	pkt := make([]byte, 0, 128)

	// Protocol version 10
	pkt = append(pkt, 0x0a)

	// Server version
	pkt = append(pkt, []byte(c.server.version)...)
	pkt = append(pkt, 0x00)

	// Connection ID
	connIDBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(connIDBuf, c.connID)
	pkt = append(pkt, connIDBuf...)

	// Auth plugin data part 1 (first 8 bytes of scramble)
	pkt = append(pkt, c.scramble[:8]...)

	// Filler
	pkt = append(pkt, 0x00)

	// Capability flags lower (little-endian): advertise only implemented
	// capabilities (includes CLIENT_COMPRESS 0x0020; CLIENT_SSL 0x0800 only
	// when TLS is configured).
	if tlsConf, _ := c.server.tlsSnapshot(); tlsConf != nil {
		pkt = append(pkt, 0xff, 0xff)
	} else {
		pkt = append(pkt, 0xff, 0xf7)
	}

	// Character set (utf8mb4_general_ci = 45 = 0x2d)
	pkt = append(pkt, 0x2d)

	// Status flags
	pkt = append(pkt, 0x02, 0x00)

	// Capability flags upper (little-endian): advertise only implemented
	// flags (MULTI_STATEMENTS | MULTI_RESULTS | PS_MULTI_RESULTS |
	// PLUGIN_AUTH | CLIENT_CONNECT_ATTRS | PLUGIN_AUTH_LENENC_CLIENT_DATA |
	// CLIENT_SESSION_TRACK | CLIENT_DEPRECATE_EOF = 0x01bf).
	pkt = append(pkt, 0xbf, 0x01)

	// Auth plugin data length
	pkt = append(pkt, 0x15)

	// Reserved
	pkt = append(pkt, make([]byte, 10)...)

	// Auth plugin data part 2 (remaining 12 bytes of scramble + null terminator)
	pkt = append(pkt, c.scramble[8:]...)
	pkt = append(pkt, 0x00) // null terminator for auth data part 2

	// Auth plugin name
	pkt = append(pkt, []byte(c.server.announcedAuthPlugin())...)
	pkt = append(pkt, 0x00)

	c.sequence = 0
	return c.writePacket(pkt, 0)
}

// Capability flags of the handshake response.
const (
	// mysqlClientFoundRows: affected rows of an UPDATE count matched rows;
	// without it, changed rows (Result.ChangedRows).
	mysqlClientFoundRows     = 0x00000002
	mysqlClientConnectWithDB = 0x00000008
	mysqlClientSSL           = 0x00000800
	mysqlClientPluginAuth    = 0x00080000
	// mysqlClientMultiStatements: the client may send several ';'-separated
	// statements in one COM_QUERY.
	mysqlClientMultiStatements = 0x00010000
	// mysqlClientMultiResults: the client reads several result sets of one
	// statement (a CALL whose procedure runs several SELECTs).
	mysqlClientMultiResults = 0x00020000
	// mysqlClientDeprecateEOF: omit intermediate EOF packets and replace
	// terminating EOF packets with 0xfe OK packets (MySQL 5.7.5+ / 8.x).
	mysqlClientDeprecateEOF = 0x01000000
)

func (c *MySQLClient) deprecatesEOF() bool {
	return c.capabilities&mysqlClientDeprecateEOF != 0
}

// errMySQLInsecureTransport is returned when TLS is required and the client
// did not upgrade.
var errMySQLInsecureTransport = errors.New("connections using insecure transport are prohibited")

// bufferedConn is a connection whose reads first drain r, a reader over it
// that may have buffered bytes past the last packet.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) { return b.r.Read(p) }

// readHandshakePacket reads one packet of the connection phase.
func (c *MySQLClient) readHandshakePacket() ([]byte, error) {
	// An authentication exchange inside a command (COM_CHANGE_USER) waits
	// for the client's answer to what was batched.
	if err := c.flushOutput(); err != nil {
		return nil, err
	}
	header := make([]byte, 4)
	if _, err := io.ReadFull(c.reader, header); err != nil {
		return nil, err
	}

	length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	c.sequence = header[3] // track sequence from client

	// Validate payload size to prevent DoS via unbounded allocation
	if length <= 0 || length > maxMySQLHandshakePayloadBytes {
		return nil, fmt.Errorf("invalid handshake payload length: %d", length)
	}

	payload := make([]byte, length)
	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// readHandshakeResponse reads the client's handshake response, first
// upgrading the connection to TLS when the client sends an SSL request.
func (c *MySQLClient) readHandshakeResponse() error {
	payload, err := c.readHandshakePacket()
	if err != nil {
		return err
	}

	tlsConf, requireTLS := c.server.tlsSnapshot()
	// An SSL request is the first 32 bytes of a handshake response with
	// CLIENT_SSL set; the full response follows over TLS.
	if len(payload) == 32 && binary.LittleEndian.Uint32(payload[0:4])&mysqlClientSSL != 0 {
		if tlsConf == nil {
			return errors.New("client requested TLS, which this server does not offer")
		}
		// The client sends its TLS ClientHello right after the SSL
		// request, so the reader may already hold it; reading the TLS
		// handshake from the raw connection lost those bytes and the
		// connection hung until the handshake timeout.
		tlsConn := tls.Server(&bufferedConn{Conn: c.conn, r: c.reader}, tlsConf)
		if err := tlsConn.SetDeadline(time.Now().Add(mysqlHandshakeTimeout)); err != nil {
			return err
		}
		if err := tlsConn.Handshake(); err != nil {
			return fmt.Errorf("TLS handshake: %w", err)
		}
		c.conn = tlsConn
		c.reader = bufio.NewReader(tlsConn)
		if payload, err = c.readHandshakePacket(); err != nil {
			return err
		}
	} else if requireTLS {
		if err := c.sendErrorPacket(3159, "Connections using insecure transport are prohibited while --require_secure_transport=ON."); err != nil {
			return errors.Join(errMySQLInsecureTransport, err)
		}
		return errMySQLInsecureTransport
	}

	// Parse handshake response
	// Format: [capFlags:4][maxPacketSize:4][charset:1][reserved:23][username:NUL][authResp...][database:NUL]
	if len(payload) < 32 {
		return fmt.Errorf("handshake response too short: %d", len(payload))
	}

	capFlags := binary.LittleEndian.Uint32(payload[0:4])
	c.handshakeCharset = charsetForCollationID(payload[8])
	c.handshakeCollation = collationNameForID(payload[8])
	if c.session != nil {
		c.session.SetConnectionCharset(c.handshakeCharset)
		c.session.SetConnectionCollation(c.handshakeCollation)
	}
	offset := 4 + 4 + 1 + 23 // skip capFlags(4) + maxPacketSize(4) + charset(1) + reserved(23) = 32

	// Read username (null-terminated)
	if offset < len(payload) {
		end := offset
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		if end == len(payload) {
			return fmt.Errorf("handshake username is not null-terminated")
		}
		if end-offset > maxMySQLUsernameBytes {
			return fmt.Errorf("handshake username is too long: %d bytes", end-offset)
		}
		c.username = string(payload[offset:end])
		offset = end + 1 // skip null terminator
	}

	// Read auth response (length-prefixed; a length-encoded integer with
	// CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, the same byte when below 251)
	if offset < len(payload) {
		authLen := int(payload[offset])
		offset++
		if authLen >= 0xfb {
			return fmt.Errorf("handshake auth response is too long")
		}
		if authLen > maxMySQLAuthResponseBytes {
			return fmt.Errorf("handshake auth response is too long: %d bytes", authLen)
		}
		if offset+authLen > len(payload) {
			return fmt.Errorf("handshake auth response truncated")
		}
		c.authResponse = make([]byte, authLen)
		copy(c.authResponse, payload[offset:offset+authLen])
		offset += authLen
	}

	c.capabilities = capFlags
	if c.session != nil {
		c.session.SetReportChangedRows(capFlags&mysqlClientFoundRows == 0)
	}

	// The database follows only with CLIENT_CONNECT_WITH_DB; otherwise the
	// next string is the auth plugin name, which was taken for the
	// database (DATABASE() returned 'mysql_native_password').
	if capFlags&mysqlClientConnectWithDB != 0 && offset < len(payload) {
		end := offset
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		if end > offset {
			if end-offset > maxMySQLDatabaseBytes {
				return fmt.Errorf("handshake database name is too long: %d bytes", end-offset)
			}
			c.database = string(payload[offset:end])
		}
		offset = end + 1
	}
	if capFlags&mysqlClientPluginAuth != 0 && offset < len(payload) {
		end := offset
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		if end-offset <= 64 {
			c.clientPlugin = string(payload[offset:end])
		}
		if end < len(payload) {
			offset = end + 1
		} else {
			offset = end
		}
	}
	if capFlags&mysqlClientConnectAttrs != 0 && offset < len(payload) {
		attrs, err := parseConnectAttrs(payload[offset:])
		if err != nil {
			return fmt.Errorf("handshake connect attributes: %w", err)
		}
		c.setConnectAttrs(attrs)
	}

	return nil
}

// handleCommand handles a MySQL command. Its response packets are
// collected and sent with one write (a result set used to cost two write
// syscalls per row, 80% of a 100-row range query's time).
func (c *MySQLClient) handleCommand() error {
	c.batchWrites = true
	err := c.handleCommandPacket()
	c.batchWrites = false
	if ferr := c.flushOutput(); err == nil {
		err = ferr
	}
	c.drain.leave()
	if err == nil && c.session != nil && c.session.TakeRelease() {
		// COMMIT/ROLLBACK RELEASE: MySQL ends the session once it answered.
		c.quit = true
		return io.EOF
	}
	return err
}

func (c *MySQLClient) handleCommandPacket() error {
	if c.conn != nil {
		if err := c.conn.SetReadDeadline(time.Now().Add(c.server.idleTimeout())); err != nil {
			return err
		}
	}

	command, data, err := c.readCommandPacket()
	if err != nil {
		return err
	}
	if !c.drain.enter() {
		c.quit = true // not the client's abort
		return io.EOF // the server is shutting down
	}

	if command != MySQLComQuit && command != MySQLComPing {
		c.server.mu.Lock()
		admission := c.server.admission
		c.server.mu.Unlock()
		if admission != nil {
			if err := admission.Admit(false); err != nil {
				return c.sendErrorPacket(1040, "Too many connections; server overloaded, retry later")
			}
		}
	}

	switch command {
	case MySQLComQuit:
		c.quit = true
		return io.EOF

	case MySQLComQuery:
		text := c.clientText(string(data))
		c.activity.begin(text)
		defer c.activity.end()
		return c.handleQueryText(text)

	case MySQLComProcessKill:
		if len(data) < 4 {
			return c.sendErrorPacket(1094, "Unknown thread id")
		}
		return c.kill(binary.LittleEndian.Uint32(data), false)

	case MySQLComPing:
		return c.sendOKPacket(0, 0)

	case MySQLComInitDB:
		if len(data) > maxMySQLDatabaseBytes {
			return c.sendErrorPacket(0, "database name too long")
		}
		if err := c.selectDatabase(string(data)); err != nil {
			return c.sendSelectError(err)
		}
		return c.sendOKPacket(0, 0)

	case MySQLComStmtPrepare:
		return c.handleStmtPrepare(c.clientText(string(data)))

	case MySQLComStmtExecute:
		return c.handleStmtExecute(data)

	case MySQLComStmtSendLongData:
		return c.handleStmtSendLongData(data)

	case MySQLComStmtClose:
		return c.handleStmtClose(data)

	case MySQLComStmtReset:
		return c.handleStmtReset(data)

	case MySQLComStmtFetch:
		return c.handleStmtFetch(data)

	case MySQLComStatistics:
		return c.handleStatistics()

	case MySQLComFieldList:
		return c.handleFieldList(data)

	case MySQLComProcessInfo:
		return c.handleProcessInfo()

	case MySQLComResetConnection:
		return c.handleResetConnection()

	case MySQLComChangeUser:
		return c.handleChangeUser(data)

	case MySQLComRegisterSlave:
		return c.handleRegisterReplica(data)

	case MySQLComBinlogDumpGTID:
		return c.handleBinlogDumpGTID(data)

	case MySQLComRefresh:
		return c.sendOKPacket(0, 0)

	case MySQLComSetOption:
		// mysqli's multi_query and libmysqlclient's
		// mysql_set_server_option turn multi-statements on and off here
		// rather than at connect; it was an unsupported command.
		if len(data) < 2 {
			return c.sendErrorPacket(1047, "Malformed COM_SET_OPTION")
		}
		switch binary.LittleEndian.Uint16(data) {
		case 0: // MYSQL_OPTION_MULTI_STATEMENTS_ON
			c.capabilities |= mysqlClientMultiStatements
		case 1: // MYSQL_OPTION_MULTI_STATEMENTS_OFF
			c.capabilities &^= mysqlClientMultiStatements
		default:
			return c.sendErrorPacket(1047, "Unknown COM_SET_OPTION option")
		}
		seq := c.sequence + 1
		c.sequence = seq
		return c.sendEOFPacket(seq)

	case MySQLComShutdown:
		return c.sendErrorPacket(1047, "SHUTDOWN not supported")

	default:
		return c.sendErrorPacket(1047, "Unsupported command")
	}
}

func (c *MySQLClient) readCommandPacket() (byte, []byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(c.reader, header); err != nil {
		return 0, nil, err
	}

	length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	seq := header[3]
	c.sequence = seq
	if length <= 0 || length > maxMySQLPayloadSize {
		return 0, nil, fmt.Errorf("invalid command payload length: %d", length)
	}

	var commandBuf [1]byte
	if _, err := io.ReadFull(c.reader, commandBuf[:]); err != nil {
		return 0, nil, err
	}
	command := commandBuf[0]
	maxPayload := maxMySQLCommandPayloadFor(command, c.server.maxPacket())
	if length > maxPayload {
		c.sendPacketTooLarge(length - 1)
		return 0, nil, fmt.Errorf("command payload too large for 0x%02x: %d bytes exceeds %d", command, length, maxPayload)
	}

	data := make([]byte, length-1)
	if len(data) > 0 {
		if _, err := io.ReadFull(c.reader, data); err != nil {
			return 0, nil, err
		}
	}

	totalPayload := length
	for length == maxMySQLPayloadSize {
		if _, err := io.ReadFull(c.reader, header); err != nil {
			return 0, nil, err
		}
		length = int(header[0]) | int(header[1])<<8 | int(header[2])<<16
		seq++
		if header[3] != seq {
			return 0, nil, fmt.Errorf("invalid command packet sequence: got %d want %d", header[3], seq)
		}
		if length > maxMySQLPayloadSize {
			return 0, nil, fmt.Errorf("invalid command payload length: %d", length)
		}
		if totalPayload+length > maxPayload {
			c.sendPacketTooLarge(length)
			return 0, nil, fmt.Errorf("command payload too large for 0x%02x: %d bytes exceeds %d", command, totalPayload+length, maxPayload)
		}
		if length == 0 {
			break
		}
		chunk := make([]byte, length)
		if _, err := io.ReadFull(c.reader, chunk); err != nil {
			return 0, nil, err
		}
		data = append(data, chunk...)
		totalPayload += length
	}

	return command, data, nil
}

// sendPacketTooLarge reports ER_NET_PACKET_TOO_LARGE before the connection
// is closed; the client used to see only a reset connection. The rest of
// the oversized packet (unread bytes, at most one 16 MiB packet) is read
// first: closing while the client still writes resets the connection
// before the client reads the error.
func (c *MySQLClient) sendPacketTooLarge(unread int) {
	if _, err := io.CopyN(io.Discard, c.reader, int64(unread)); err != nil {
		return
	}
	_ = c.sendErrorPacket(1153, "Got a packet bigger than 'max_allowed_packet' bytes")
}

// maxMySQLCommandPayloadFor returns the largest payload accepted for a
// command; statements are bounded by maxPacket (max_allowed_packet).
func maxMySQLCommandPayloadFor(command byte, maxPacket int) int {
	switch command {
	case MySQLComQuery, MySQLComStmtPrepare:
		return 1 + maxPacket
	case MySQLComInitDB:
		return 1 + maxMySQLDatabaseBytes + 1024
	case MySQLComStmtSendLongData:
		return maxMySQLPayloadSize
	case MySQLComStmtExecute:
		return max(maxMySQLCommandPayloadBytes, 1+maxPacket)
	case MySQLComFieldList:
		return 1 + maxMySQLIdentifierBytes*2 + 1
	case MySQLComQuit, MySQLComPing, MySQLComStatistics, MySQLComProcessInfo,
		MySQLComResetConnection, MySQLComRefresh, MySQLComShutdown:
		return 1
	case MySQLComStmtClose, MySQLComStmtReset, MySQLComProcessKill:
		return 5
	case MySQLComSetOption:
		return 3
	case MySQLComStmtFetch:
		return 9
	default:
		return maxMySQLCommandPayloadBytes
	}
}

// mysqlErrAccessDenied is ER_TABLEACCESS_DENIED_ERROR — used when the
// authenticated user lacks the permission a statement requires.
const mysqlErrAccessDenied uint16 = 1142

// requiredMySQLPermission classifies a SQL statement into the permission
// action the authenticated user must hold, mirroring the classification model
// of pkg/server's checkPermission (first-keyword based, which also prevents
// multi-statement bypass like "SELECT 1;DROP TABLE"). It returns the required
// action and whether a permission check is needed at all: pure
// session/transaction-control statements read or write no table data and need
// no permission. Unknown statement shapes return ("", true) and MUST be denied
// for non-admin users (fail-closed).
func requiredMySQLPermission(sql string) (string, bool) {
	trimmed := skipPlainComments(sql)
	firstWord := trimmed
	// "COMMIT;" (OpenEMR's installer) is COMMIT: a statement's terminator
	// ends its first word too.
	if idx := strings.IndexAny(trimmed, " \t\n\r(;"); idx > 0 {
		firstWord = trimmed[:idx]
	}
	action := strings.ToUpper(firstWord)
	switch action {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER":
		return action, true
	case "WITH":
		// WITH ... SELECT reads; WITH ... INSERT|UPDATE|DELETE writes.
		return query.WithStatementKind(trimmed), true
	case "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "VALUES", "TABLE":
		// Read statements require SELECT privilege.
		return "SELECT", true
	case "REPLACE":
		return "INSERT", true
	case "TRUNCATE":
		// MySQL requires the DROP privilege for TRUNCATE TABLE.
		return "DROP", true
	case "SET", "USE", "BEGIN", "START", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "XA":
		// Session/transaction control: no table data is read or written.
		return "", false
	default:
		// Fail closed: unknown statements (GRANT, REVOKE, anything unparsed)
		// are admin-only.
		return "", true
	}
}

// skipPlainComments drops whitespace and /* */, -- and # comments from the
// start of sql. An executable comment (/*! ... */) is statement text and
// stays, so the statement falls to the fail-closed default.
func skipPlainComments(sql string) string {
	for {
		sql = strings.TrimSpace(sql)
		switch {
		case strings.HasPrefix(sql, "/*!"):
			return sql
		case strings.HasPrefix(sql, "/*"):
			end := strings.Index(sql[2:], "*/")
			if end < 0 {
				return ""
			}
			sql = sql[end+4:]
		case query.IsDashComment(sql, 0), strings.HasPrefix(sql, "#"):
			end := strings.IndexByte(sql, '\n')
			if end < 0 {
				return ""
			}
			sql = sql[end+1:]
		default:
			return sql
		}
	}
}

// authorizeStatement enforces per-statement authorization for the
// authenticated MySQL user, mirroring pkg/server's checkPermission model.
// When no authenticator is configured or it is disabled, all statements are
// allowed so embedded/no-auth deployments keep their existing behavior.
func (c *MySQLClient) authorizeStatement(sql string) error {
	authenticator, enabled := c.server.authSnapshot()
	if !enabled {
		return nil
	}
	user, err := authenticator.GetUser(c.username)
	if err != nil {
		return fmt.Errorf("access denied for user '%s'", c.username)
	}
	if user.IsAdmin {
		return nil
	}
	action, needsCheck := requiredMySQLPermission(sql)
	if !needsCheck {
		if stmt, err := query.Parse(sql); err == nil && engine.SetsServerVariables(stmt) {
			return &mysqlCodeError{code: 1227, msg: "Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation"}
		}
		return nil
	}
	globalCheck := func() error {
		if action == "" || !authenticator.HasPermission(c.username, c.database, "", action) {
			return fmt.Errorf("access denied for user '%s' (missing %s permission)", c.username, actionOrStatement(action))
		}
		return nil
	}
	stmt, err := query.Parse(sql)
	if err != nil {
		// Unparsable text fails at execution anyway; keep the global check.
		return globalCheck()
	}
	checks, adminOnly, tableless := query.RequiredTableAccess(stmt)
	if adminOnly {
		// Stored programs: also a user holding every privilege on every
		// table, when the body needs no administrator (query.RoutineAccess).
		if routine, bodyAdmin := query.RoutineAccess(stmt); routine && !bodyAdmin && authenticator.HasPermission(c.username, c.database, "", "*") {
			return nil
		}
		return fmt.Errorf("access denied for user '%s' (statement requires an administrator)", c.username)
	}
	if tableless {
		// Reads no table (SELECT 1, SELECT NOW()): drivers issue these while
		// connecting, so any user who may read some table may run them.
		if !authenticator.HasActionOnAnyTable(c.username, "SELECT") {
			return fmt.Errorf("access denied for user '%s' (missing SELECT permission)", c.username)
		}
		return nil
	}
	if len(checks) == 0 {
		return globalCheck()
	}
	for _, chk := range checks {
		if !authenticator.HasPermission(c.username, c.database, chk.Table, chk.Action) {
			return fmt.Errorf("access denied for user '%s' (missing %s permission on table '%s')", c.username, chk.Action, chk.Table)
		}
	}
	return nil
}

// handleUserStatement runs an admin-only user-management statement against
// the shared authenticator (and its persistent store).
func (c *MySQLClient) handleUserStatement(sql string) error {
	var clientIP string
	if c.conn != nil {
		clientIP = auth.SourceFromAddr(c.conn.RemoteAddr())
	}
	authenticator, enabled := c.server.authSnapshot()
	if !enabled {
		return c.sendErrorPacket(1227, "user management requires authentication to be enabled")
	}
	// SET PASSWORD of the session's own account needs no privilege.
	parsed, parseErr := auth.ParseUserStatement(sql)
	self := parseErr == nil && parsed.BindCurrentUser(c.username)
	user, err := authenticator.GetUser(c.username)
	if !self && (err != nil || !user.IsAdmin) {
		denyErr := fmt.Errorf("access denied for user '%s' (user management requires an administrator)", c.username)
		if db := c.engineDB(); db != nil {
			db.LogAdminEvent(c.username, "USER_MANAGEMENT_DENIED", clientIP, denyErr)
		}
		return c.sendErrorPacket(1227, denyErr.Error())
	}
	st, err := parsed, parseErr
	if err != nil {
		return c.sendErrorPacket(1064, err.Error())
	}
	auditAction := fmt.Sprintf("%s %s", st.Kind, st.AuditTarget())
	if st.Kind == "GRANT" || st.Kind == "REVOKE" {
		target := st.Table
		if target == "" {
			target = "*"
		}
		if st.Database != "" {
			target = st.Database + "." + target
		}
		auditAction = fmt.Sprintf("%s %s ON %s (%s)", st.Kind, strings.Join(st.Actions, ","), target, st.Username)
	}
	execErr := authenticator.ExecUserStatement(st)
	if db := c.engineDB(); db != nil {
		db.LogAdminEvent(c.username, auditAction, clientIP, execErr)
	}
	if errors.Is(execErr, auth.ErrNoMatchingUser) {
		return c.sendErrorPacket(1133, execErr.Error())
	}
	if execErr != nil {
		return c.sendErrorPacket(1396, execErr.Error())
	}
	if c.session != nil {
		notes := make([]engine.Diagnostic, len(st.Notes))
		for i, n := range st.Notes {
			notes[i] = engine.Diagnostic{Level: "Note", Code: n.Code, Message: n.Message}
		}
		c.session.RecordConditions(notes)
	}
	return c.sendOKPacket(0, 0)
}

func actionOrStatement(action string) string {
	if action == "" {
		return "required"
	}
	return action
}

// queryContext returns the per-command execution context: the connection's
// base context with the standard statement timeout and, when the connection
// has a username, the row-level-security user identity. Without this, RLS
// policies evaluated on the MySQL wire path would see an empty user.
func (c *MySQLClient) queryContext() (context.Context, context.CancelFunc) {
	baseCtx := c.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if c.username != "" {
		baseCtx = context.WithValue(baseCtx, security.RLSUserKey, c.username)
		if authenticator, enabled := c.server.authSnapshot(); enabled {
			if user, err := authenticator.GetUser(c.username); err == nil && user != nil && user.IsAdmin {
				baseCtx = context.WithValue(baseCtx, security.RLSRolesKey, []string{"admin"})
				baseCtx = context.WithValue(baseCtx, security.RLSRoleKey, "admin")
			}
		}
	}
	if c.conn != nil {
		if ip := auth.SourceFromAddr(c.conn.RemoteAddr()); ip != "" {
			baseCtx = engine.WithAuditClientIP(baseCtx, ip)
		}
	}
	// No deadline: MySQL bounds no statement by default (max_execution_time
	// limits SELECTs, applied by the engine). A fixed 30 s cut every longer
	// LOAD DATA, ALTER TABLE, bulk UPDATE or dump with error 3024. KILL
	// QUERY and a closed connection cancel it.
	ctx, cancel := context.WithCancel(baseCtx)
	c.activity.setCancel(cancel)
	return ctx, func() {
		c.activity.setCancel(nil)
		cancel()
	}
}

// handleQueryText runs a COM_QUERY. With CLIENT_MULTI_STATEMENTS a query
// may hold several ';'-separated statements: each sends its own result,
// all but the last with SERVER_MORE_RESULTS_EXISTS, and the first error
// ends the query, as in MySQL. They failed with a parse error, while the
// handshake advertised the capability.
func (c *MySQLClient) handleQueryText(sql string) error {
	c.notePrepCacheQuery(sql)
	if c.capabilities&mysqlClientMultiStatements == 0 || !strings.Contains(sql, ";") {
		return c.handleOneQuery(sql)
	}
	var stmts []string
	for _, s := range query.SplitStatements(sql) {
		s = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), ";"))
		if s != "" {
			stmts = append(stmts, s)
		}
	}
	if len(stmts) <= 1 {
		return c.handleOneQuery(sql)
	}
	defer func() { c.moreResults = false }()
	for i, s := range stmts {
		c.moreResults = i < len(stmts)-1
		c.errorSent = false
		if err := c.handleOneQuery(s); err != nil {
			return err
		}
		if c.errorSent {
			return nil
		}
	}
	return nil
}

// handleOneQuery runs one statement of a COM_QUERY.
func (c *MySQLClient) handleOneQuery(sql string) error {
	switch commentOnlyQuery(sql) {
	case queryEmpty:
		return c.sendErrorPacket(1065, "Query was empty")
	case queryOnlyComments:
		return c.sendOKPacket(0, 0)
	}
	if c.server.databaseSet() != nil {
		ctx, cancel := c.queryContext()
		handled, err := c.handleDatabaseStatement(ctx, sql)
		cancel()
		if handled {
			return err
		}
	}
	if isKillStatement(sql) {
		return c.handleKill(sql)
	}
	if ok, full := showProcesslist(sql); ok {
		return c.processList(full)
	}
	if handled, err := c.handleBinlogShow(sql); handled {
		return err
	}
	if handled, err := c.handleReplicaSQL(sql); handled {
		return err
	}
	if handled, err := c.handleShowCreateUser(sql); handled {
		return err // mysql_show_grants.go
	}
	if handled, err := c.handleShowGrants(sql); handled {
		return err // mysql_show_grants.go
	}
	if hasPrefixIgnoreCase(strings.TrimSpace(sql), "LOAD") {
		if stmt, err := query.Parse(sql); err == nil {
			if ld, ok := stmt.(*query.LoadDataStmt); ok && ld.Local {
				return c.handleLoadDataLocal(sql, ld) // mysql_load_data.go
			}
		}
	}
	return c.handleQuery(sql)
}

// handleQuery handles a SQL query
func (c *MySQLClient) handleQuery(sql string) error {
	if len(sql) > c.server.maxPacket() {
		return c.sendErrorPacket(1153, "query too large: it exceeds max_allowed_packet")
	}
	sql = strings.TrimSpace(sql)

	// CREATE/DROP/ALTER USER, GRANT and REVOKE change accounts, not tables.
	if auth.IsUserStatement(sql) {
		return c.handleUserStatement(sql)
	}

	// Per-statement authorization: without this check any authenticated MySQL
	// user (e.g. SELECT-only) could execute arbitrary statements.
	if err := c.authorizeStatement(sql); err != nil {
		var coded *mysqlCodeError
		if errors.As(err, &coded) {
			return c.sendErrorPacket(coded.code, coded.msg)
		}
		return c.sendErrorPacket(mysqlErrAccessDenied, sanitizeMySQLError(err))
	}

	ctx, cancel := c.queryContext()
	defer cancel()
	defer c.watchClientClose(sql, cancel)()

	// Fast-path write/DDL/control statements directly to Exec without a wasted
	// Query() probe (which previously acquired a slot, parsed, failed with
	// errNotAQuery, and re-executed through Exec).
	if !isExecOnlyStatement(sql) {
		// Try to execute as query first (SELECT, SHOW, DESCRIBE, CALL, RETURNING, etc.).
		// A large SELECT result is sent while it is read (textRowStreamer).
		streamer := &textRowStreamer{c: c}
		var rows *engine.Rows
		err := c.execWithGuard(sql, func() error {
			var qerr error
			rows, qerr = c.engineDB().Query(engine.WithRowStreamer(ctx, streamer), sql)
			return qerr
		})
		if streamer.w != nil {
			if err != nil {
				if errors.Is(err, errResultValueTooLarge) {
					return c.sendErrorPacket(0, "result value too large")
				}
				return c.sendEngineError(err) // after the rows sent
			}
			defer rows.Close()
			return streamer.w.finish()
		}
		if err == nil {
			defer rows.Close()
			if rows.FromCall() && len(rows.Columns()) > 0 && c.capabilities&mysqlClientMultiResults != 0 {
				return c.sendCallResults(rows, c.sendResultSetFromRows)
			}
			return c.sendResultSetFromRows(rows)
		}
		var callErr *engine.CallResultsError
		if errors.As(err, &callErr) {
			return c.sendCallResultsThenError(callErr, c.sendResultSetFromRows)
		}

		// A read statement that failed as a query should surface its real error
		// (e.g. "table not found") instead of falling through to the Exec path,
		// which would mask it with "unsupported statement type".
		if isReadStatement(sql) {
			return c.sendEngineError(err)
		}
	}

	// Execute as exec (INSERT, UPDATE, DELETE, SET, USE, CREATE, etc.)
	var prevSchema string
	var prevTrackedVars map[string]string
	if c.tracksSessionState() && (hasPrefixIgnoreCase(sql, "SET") || hasPrefixIgnoreCase(sql, "USE")) {
		prevSchema, prevTrackedVars = c.snapshotTrackedVars()
	}
	var result engine.Result
	err := c.execWithGuard(sql, func() error {
		var eerr error
		result, eerr = c.engineDB().Exec(ctx, sql)
		return eerr
	})
	if err != nil {
		return c.sendEngineError(err)
	}
	if prevTrackedVars != nil {
		c.diffTrackedVars(prevSchema, prevTrackedVars)
	}

	rowsAffected := uint64(0)
	if n := c.affectedRows(result); n > 0 {
		rowsAffected = uint64(n)
	}
	c.recordBinlogStatement(sql, rowsAffected)
	lastInsertID := uint64(0)
	if id := result.OKInsertID(); id > 0 {
		lastInsertID = uint64(id)
	}

	return c.sendOKPacketInfo(rowsAffected, lastInsertID, c.updateInfo(result))
}

const (
	queryHasStatement = iota
	queryEmpty
	queryOnlyComments
)

// commentOnlyQuery classifies a COM_QUERY that holds no statement: MySQL
// answers an empty one with error 1065 and one of only comments with OK.
// The mysql client of MySQL 8.4 keeps comments by default and sends the
// "-- ..." header lines of a mysqldump file as their own query, so loading
// a dump failed on its first line with "empty statement".
func commentOnlyQuery(sql string) int {
	trimmed := strings.TrimSpace(sql)
	switch {
	case trimmed == "" || trimmed == ";":
		return queryEmpty
	case query.IsDashComment(trimmed, 0), strings.HasPrefix(trimmed, "#"),
		strings.HasPrefix(trimmed, "/*") && !strings.HasPrefix(trimmed, "/*!"):
	default:
		return queryHasStatement
	}
	tokens, err := query.Tokenize(trimmed)
	if err != nil {
		return queryHasStatement
	}
	for _, tok := range tokens {
		if tok.Type != query.TokenEOF && tok.Type != query.TokenSemicolon {
			return queryHasStatement
		}
	}
	return queryOnlyComments
}

// isReadStatement reports whether sql begins with a read/query keyword, so a
// failed Query should not be retried as an Exec.
func isReadStatement(sql string) bool {
	// A parenthesized query ((SELECT ...) UNION (SELECT ...), Laravel's
	// union builder) is a read too.
	sql = strings.TrimLeft(sql, " \t\r\n(")
	if hasPrefixIgnoreCase(sql, "WITH") {
		return query.WithStatementKind(sql) == "SELECT"
	}
	return hasPrefixIgnoreCase(sql, "SELECT") ||
		hasPrefixIgnoreCase(sql, "SHOW") || hasPrefixIgnoreCase(sql, "DESCRIBE") ||
		hasPrefixIgnoreCase(sql, "DESC ") || hasPrefixIgnoreCase(sql, "EXPLAIN") ||
		hasPrefixIgnoreCase(sql, "TABLE ") || hasPrefixIgnoreCase(sql, "VALUES")
}

// isExecOnlyStatement conservatively identifies SQL statements that never
// produce a result set so handleQuery and handleStmtExecute can route them
// directly to engine.DB.Exec without a wasted Query() probe. Any ambiguous
// form (comments before the verb, INSERT/UPDATE/DELETE with RETURNING, CALL,
// EXECUTE, XA RECOVER, etc.) returns false and keeps the Query->Exec path.
func isExecOnlyStatement(sql string) bool {
	s := strings.TrimSpace(sql)
	if s == "" {
		return false
	}
	// Leading comments or parentheses might wrap a query.
	if s[0] == '(' || s[0] == '/' || s[0] == '-' || s[0] == '#' {
		return false
	}
	end := 0
	for end < len(s) {
		ch := s[end]
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_') {
			break
		}
		end++
	}
	if end == 0 {
		return false
	}
	verb := strings.ToUpper(s[:end])
	switch verb {
	case "INSERT", "REPLACE", "UPDATE", "DELETE":
		// DML with RETURNING produces a result set.
		return !containsKeywordFold(s[end:], "RETURNING")
	case "ALTER":
		// ALTER TABLE t ANALYZE|CHECK|OPTIMIZE|REPAIR PARTITION returns rows.
		return !containsKeywordFold(s[end:], "PARTITION")
	case "SET", "USE", "BEGIN", "START", "COMMIT", "ROLLBACK",
		"SAVEPOINT", "RELEASE", "CREATE", "DROP", "TRUNCATE",
		"LOCK", "UNLOCK", "PREPARE", "DEALLOCATE", "DO", "FLUSH",
		"VACUUM", "REINDEX", "RENAME":
		return true
	case "LOAD":
		// LOAD INDEX INTO CACHE returns rows; LOAD DATA/XML do not.
		rest := strings.TrimLeft(s[end:], " \t\r\n")
		return !(len(rest) >= 5 && strings.EqualFold(rest[:5], "INDEX"))
	}
	return false
}

// containsKeywordFold reports whether s contains ascii keyword kw (uppercase)
// case-insensitively. Conservative: returns true even inside string literals,
// which simply falls back to the Query->Exec path without ever misrouting.
func containsKeywordFold(s, kw string) bool {
	if len(s) < len(kw) {
		return false
	}
	for i := 0; i <= len(s)-len(kw); i++ {
		match := true
		for j := 0; j < len(kw); j++ {
			c := s[i+j]
			if c >= 'a' && c <= 'z' {
				c -= 'a' - 'A'
			}
			if c != kw[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// sendCallResults sends the result sets of a CALL as MySQL does: every
// SELECT the procedure ran, each with SERVER_MORE_RESULTS_EXISTS, then
// the OK packet that ends the CALL (send is the text or binary result
// writer). Only the last SELECT was sent.
func (c *MySQLClient) sendCallResults(rows *engine.Rows, send func(*engine.Rows) error) error {
	prev := c.moreResults
	c.moreResults = true
	for r := rows; r != nil; r = r.NextResultSet() {
		if len(r.Columns()) == 0 {
			continue
		}
		if err := send(r); err != nil {
			c.moreResults = prev
			return err
		}
	}
	c.moreResults = prev
	return c.sendOKPacket(0, 0)
}

// sendCallResultsThenError sends the result sets a CALL produced before
// it failed, each flagged SERVER_MORE_RESULTS_EXISTS, then its error, as
// MySQL does; a client without CLIENT_MULTI_RESULTS gets the error only.
func (c *MySQLClient) sendCallResultsThenError(callErr *engine.CallResultsError, send func(*engine.Rows) error) error {
	defer callErr.Rows.Close()
	if c.capabilities&mysqlClientMultiResults != 0 {
		prev := c.moreResults
		c.moreResults = true
		for r := callErr.Rows; r != nil; r = r.NextResultSet() {
			if len(r.Columns()) == 0 {
				continue
			}
			if err := send(r); err != nil {
				c.moreResults = prev
				return err
			}
		}
		c.moreResults = prev
	}
	return c.sendEngineError(callErr.Err)
}

// sendResultSetFromRows sends a MySQL result set from engine.Rows
func (c *MySQLClient) sendResultSetFromRows(rows *engine.Rows) error {
	if rows == nil {
		return c.sendOKPacket(0, 0)
	}
	columns := rows.Columns()
	if len(columns) == 0 {
		// A zero-column result set is invalid in the MySQL protocol: the column
		// count packet (0x00) collides with an OK packet and crashes clients.
		// Respond with an OK packet instead (SELECT ... INTO OUTFILE reports
		// the rows it wrote).
		return c.sendOKPacket(uint64(rows.AffectedRows()), 0)
	}
	w, err := c.beginTextResult(rows, c.warningCount())
	if err != nil {
		return err
	}

	// 4. Send row data packets
	for rows.Next() {
		row := make([]interface{}, len(columns))
		dest := make([]interface{}, len(columns))
		for i := range dest {
			dest[i] = &row[i]
		}

		if err := rows.Scan(dest...); err != nil {
			// Surface the scan failure instead of silently dropping the row,
			// which would return a "successful" result set with fewer rows
			// than exist. Matches sendBinaryResultSetFromRows.
			return c.sendEngineError(err)
		}
		if err := w.writeRow(row); err != nil {
			if errors.Is(err, errResultValueTooLarge) {
				return c.sendErrorPacket(0, "result value too large")
			}
			return err
		}
	}
	return w.finish()
}

// textResultWriter sends a text result set: beginTextResult sends its
// column count, definitions and EOF, writeRow each row, finish the final
// EOF. A streamed result (textRowStreamer) writes its rows while the
// statement runs.
type textResultWriter struct {
	c                        *MySQLClient
	seq                      byte
	scales                   []int
	jsonCols, jsonStringCols []bool
	conv                     *resultConversion
	yearCols                 []bool
	zerofillCols             []int
}

var errResultValueTooLarge = errors.New("result value too large")

// beginTextResult sends a result set's header for rows (whose values type
// the columns); warnings is the count its EOF carries.
func (c *MySQLClient) beginTextResult(rows *engine.Rows, warnings uint16) (*textResultWriter, error) {
	columns := rows.Columns()
	// Continue the command's packet sequence (a multi-statement query
	// sends several results) and keep c.sequence current, so an error
	// packet after some rows still follows the last packet sent.
	seq := c.sequence + 1

	// 1. Send column count packet
	countPkt := appendLenEncInt(nil, uint64(len(columns)))
	if err := c.writePacket(countPkt, seq); err != nil {
		return nil, err
	}
	c.sequence = seq
	seq++

	// 2. Send column definition packets
	defs := c.buildColumnDefinitionsForRows(columns, rows)
	w := &textResultWriter{
		c:              c,
		scales:         textFloatScales(decimalScales(defs), defs),
		jsonCols:       jsonColumns(defs),
		jsonStringCols: rows.JSONStringColumns(),
		conv:           c.resultConversionFor(defs),
		yearCols:       yearColumns(defs),
		zerofillCols:   zerofillColumns(defs),
	}
	for _, def := range defs {
		pkt := c.buildColumnDefPacketWithDefinition(def)
		if err := c.writePacket(pkt, seq); err != nil {
			return nil, err
		}
		c.sequence = seq
		seq++
	}

	// 3. Send intermediate EOF packet (end of column definitions) unless
	// CLIENT_DEPRECATE_EOF was negotiated.
	if !c.deprecatesEOF() {
		pkt := []byte{0xfe}
		pkt = appendUint16LE(pkt, warnings)
		pkt = appendUint16LE(pkt, c.statusFlags())
		if err := c.writePacket(pkt, seq); err != nil {
			return nil, err
		}
		c.sequence = seq
		seq++
	}
	w.seq = seq
	return w, nil
}

// writeRow formats and sends one row (formatting rewrites its values).
func (w *textResultWriter) writeRow(row []interface{}) error {
	if mysqlRowValueTooLarge(row) {
		return errResultValueTooLarge
	}
	formatDecimals(row, w.scales)
	formatJSONValues(row, w.jsonCols, w.jsonStringCols)
	w.conv.apply(row)
	formatYears(row, w.yearCols)
	formatZerofill(row, w.zerofillCols)
	pkt := w.c.buildRowPacket(row)
	if err := w.c.writePacket(pkt, w.seq); err != nil {
		return err
	}
	w.c.sequence = w.seq
	w.seq++
	return nil
}

// finish sends the EOF that ends the rows.
func (w *textResultWriter) finish() error {
	w.c.sequence = w.seq
	return w.c.sendEOFPacket(w.seq)
}

// textRowStreamer sends a large SELECT result while it is read
// (engine.WithRowStreamer). The header's EOF carries no warnings: the
// statement is still running, and the final EOF carries its count.
type textRowStreamer struct {
	c *MySQLClient
	w *textResultWriter
}

func (s *textRowStreamer) StartRows(first *engine.Rows) error {
	w, err := s.c.beginTextResult(first, 0)
	if err != nil {
		return err
	}
	s.w = w
	return nil
}

func (s *textRowStreamer) SendRow(row []interface{}) error {
	// The engine's row views the scan's values: format a copy.
	return s.w.writeRow(append([]interface{}(nil), row...))
}

// buildColumnDefPacket builds a column definition packet
func (c *MySQLClient) buildColumnDefPacket(name string) []byte {
	return c.buildColumnDefPacketWithDefinition(defaultMySQLColumnDefinition(name))
}

// columnOriginProvider is a result that knows which base-table columns its
// columns read (engine.Rows).
type columnOriginProvider interface {
	ColumnOrigins() []engine.ColumnOrigin
}

// applyColumnOrigins gives the columns that read a base table's column
// MySQL's metadata: the database, the table (its alias and name), the
// column's own name and its key flags. GUI clients find a row's table and
// unique key through them (phpMyAdmin's grid editing).
func (c *MySQLClient) applyColumnOrigins(defs []mysqlColumnDefinition, rows interface{}) {
	p, ok := rows.(columnOriginProvider)
	if !ok {
		return
	}
	origins := p.ColumnOrigins()
	if len(origins) != len(defs) {
		return
	}
	for i, o := range origins {
		def := &defs[i]
		if o.Wire != nil {
			applyWireColumn(def, o)
			continue
		}
		switch {
		case mysqlNumericType(def.typ) && o.Computed && def.flags&mysqlColumnFlagZerofill == 0, mysqlTemporalType(def.typ) && !o.Hybrid:
			def.flags |= mysqlColumnFlagBinary // as MySQL flags binary-collated results
		}
		if o.ExprItem && (def.typ == MySQLTypeVarString || def.typ == MySQLTypeString || def.typ == MySQLTypeJSON || def.typ == MySQLTypeBlob || def.typ == MySQLTypeMediumBlob || def.typ == MySQLTypeEnum || def.typ == MySQLTypeSet) {
			def.decimals = 31 // a computed string's NOT_FIXED_DEC, as MySQL sends it (GROUP_CONCAT too)
			if o.HexLiteral != 0 {
				def.decimals = 0 // 0x41, b'1': MySQL's hex/bit literal items
				if o.HexLiteral == 1 {
					def.flags |= mysqlColumnFlagUnsigned
				}
			}
		}
		if def.typ == MySQLTypeJSON {
			// A JSON column is sent binary, as MySQL stores it; a JSON
			// expression in the result character set, 4294967292 long.
			if o.OrgTable != "" {
				def.charset = mysqlCharsetBinary
			} else if def.length == 4294967295 {
				def.length = 4294967292
			}
		}
		if o.ExprItem && !o.ColumnExtreme && def.typ == MySQLTypeDouble && def.length == 22 && def.decimals == 31 {
			def.length = 23 // a computed DOUBLE's DBL_DIG + 8, as MySQL sends it (a column's is 22)
		}
		if o.Hybrid && mysqlTemporalType(def.typ) && def.charset == mysqlCharsetBinary {
			// MIN/MAX, IFNULL, GREATEST, ANY_VALUE or a scalar subquery of
			// a temporal value is MySQL's hybrid string item: sent with the
			// result character set and its length in bytes of it
			// (MAX(date_col) is utf8mb4, 40), where DATE(t) is binary, 10.
			def.charset = mysqlCharsetUTF8GeneralCI
			def.length *= 4
		}
		if o.OrgTable == "" {
			if o.NotNull {
				def.flags |= mysqlColumnFlagNotNull // COUNT(...)
			}
			if o.Expression && def.typ == MySQLTypeGeometry {
				def.flags &^= mysqlColumnFlagBlob // POINT(1, 2): BINARY only
			}
			if o.BinText && (def.typ == MySQLTypeVarString || def.typ == MySQLTypeString || def.typ == MySQLTypeBlob ||
				def.typ == MySQLTypeMediumBlob || def.typ == MySQLTypeLongBlob || def.typ == MySQLTypeTinyBlob) {
				def.flags |= mysqlColumnFlagBinary // utf8mb4_bin text, as MySQL flags it
			}
			if o.ExprItem && o.Computed {
				// Only fields carry BLOB_FLAG: a table's column or a
				// temporary table's (grouped MAX(text_col)); an item
				// (MAX(text_col), CONCAT(t, 'x'), GROUP_CONCAT) has none.
				def.flags &^= mysqlColumnFlagBlob
			}
			if o.GroupConcat && def.typ == MySQLTypeBlob {
				def.typ = MySQLTypeLongBlob
			}
			if o.ColumnExtreme && def.typ == MySQLTypeBlob {
				// MIN/MAX/ANY_VALUE or a scalar subquery of a TEXT/BLOB
				// column keeps the column's BLOB type; ungrouped it is
				// MySQL's hybrid item, its text length four bytes a
				// character of it (MAX(text_col) is 1048560).
				if o.Hybrid && def.charset != mysqlCharsetBinary {
					def.length = uint32(min(uint64(def.length)*4, 4294967295))
				}
				continue
			}
			if o.Expression && def.typ == MySQLTypeBlob && def.length > 65535 {
				// An expression's long text or blob goes out typed by its
				// length, as MySQL sends it (CONCAT(text_col, 'x') is a
				// MEDIUM_BLOB, JSON_UNQUOTE(j) a LONG_BLOB); a table
				// column of any TEXT/BLOB type is a BLOB.
				def.typ = MySQLTypeLongBlob
				if def.length <= 16777215 {
					def.typ = MySQLTypeMediumBlob
				}
			}
			continue
		}
		def.schema, def.table, def.orgTable, def.orgName = c.database, o.Table, o.OrgTable, o.OrgName
		if o.NotNull {
			def.flags |= mysqlColumnFlagNotNull
		}
		if o.PrimaryKey {
			def.flags |= mysqlColumnFlagPriKey
		}
		if o.UniqueKey {
			def.flags |= mysqlColumnFlagUniqueKey
		}
		if o.MultipleKey {
			def.flags |= mysqlColumnFlagMultipleKey
		}
		if o.AutoIncrement {
			def.flags |= mysqlColumnFlagAutoIncrement
		}
		if o.PartKey {
			def.flags |= mysqlColumnFlagPartKey
		}
		if o.NoDefault {
			def.flags |= mysqlColumnFlagNoDefault
		}
		if o.Zerofill > 0 {
			def.flags |= mysqlColumnFlagZerofill | mysqlColumnFlagUnsigned
			def.zerofill, def.length = o.Zerofill, uint32(o.Zerofill)
		}
	}
}

// applyWireColumn gives a column of an information_schema or
// performance_schema table read as it is the metadata MySQL 8.4 sends for
// it (engine.WireColumn): its database, table names, length, decimals and
// flags, and its character set (MySQL sends the temporal columns of
// information_schema in the result character set). The type is taken
// only among the string types, whose values are sent alike: a number or
// temporal value's binary encoding follows the engine's type.
func applyWireColumn(def *mysqlColumnDefinition, o engine.ColumnOrigin) {
	w := o.Wire
	def.schema, def.table, def.orgTable, def.orgName = w.Schema, o.WireTable, w.OrgTable, w.Name
	if mysqlStringType(def.typ) && mysqlStringType(w.Type) {
		def.typ = w.Type
	}
	if def.typ != MySQLTypeNull {
		def.length = w.Length
	}
	def.decimals = w.Decimals
	def.flags = w.Flags &^ mysqlColumnFlagNotNull
	if o.NotNull {
		def.flags |= mysqlColumnFlagNotNull // not under an outer join's NULL side
	}
	switch {
	case w.Binary:
		def.charset = mysqlCharsetBinary
	case def.typ != MySQLTypeJSON:
		def.charset = mysqlCharsetUTF8GeneralCI // character_set_results (resultConversionFor)
	}
}

// mysqlStringType reports the types whose values are sent as strings in
// either protocol: character and binary strings, ENUM and SET.
func mysqlStringType(t byte) bool {
	switch t {
	case MySQLTypeVarString, MySQLTypeString, MySQLTypeVarchar, MySQLTypeEnum, MySQLTypeSet,
		MySQLTypeTinyBlob, MySQLTypeMediumBlob, MySQLTypeLongBlob, MySQLTypeBlob:
		return true
	}
	return false
}

// mysqlNumericType reports the numeric column types (YEAR included).
func mysqlNumericType(t byte) bool {
	switch t {
	case MySQLTypeTiny, MySQLTypeShort, MySQLTypeInt24, MySQLTypeLong, MySQLTypeLongLong,
		MySQLTypeFloat, MySQLTypeDouble, MySQLTypeDecimal, MySQLTypeNewDecimal, MySQLTypeYear:
		return true
	}
	return false
}

// mysqlTemporalType reports DATE, DATETIME, TIMESTAMP and TIME.
func mysqlTemporalType(t byte) bool {
	switch t {
	case MySQLTypeDate, MySQLTypeDateTime, MySQLTypeTimestamp, MySQLTypeTime:
		return true
	}
	return false
}

func defaultMySQLColumnDefinition(name string) mysqlColumnDefinition {
	return mysqlColumnDefinition{
		name:     name,
		orgName:  name,
		charset:  mysqlCharsetUTF8GeneralCI,
		length:   65535,
		typ:      MySQLTypeVarString,
		decimals: 0,
	}
}

func mysqlColumnDefinitionFromDescribe(tableName string, row []interface{}) mysqlColumnDefinition {
	name := mysqlValueString(row, 0)
	def := defaultMySQLColumnDefinition(name)
	def.orgName = name
	def.table = tableName
	def.orgTable = tableName

	sqlType := mysqlValueString(row, 1)
	def.typ, def.charset, def.length, def.decimals, def.flags = mysqlColumnTypeForSQL(sqlType)
	// Integer columns hold int64 and REAL ones float64 whatever their
	// declared size (INT, FLOAT), so they are described as LONGLONG and
	// DOUBLE: LONG and FLOAT truncate values past 32 bits / single
	// precision.
	switch def.typ {
	case MySQLTypeShort, MySQLTypeInt24, MySQLTypeLong:
		def.typ, def.length = MySQLTypeLongLong, 20
	case MySQLTypeFloat:
		def.typ, def.length = MySQLTypeDouble, 22
	}

	if strings.EqualFold(mysqlValueString(row, 2), "NO") {
		def.flags |= mysqlColumnFlagNotNull
	}
	switch strings.ToUpper(mysqlValueString(row, 3)) {
	case "PRI":
		def.flags |= mysqlColumnFlagPriKey | mysqlColumnFlagNotNull
	case "UNI":
		def.flags |= mysqlColumnFlagUniqueKey
	}
	if strings.Contains(strings.ToLower(mysqlValueString(row, 5)), "auto_increment") {
		def.flags |= mysqlColumnFlagAutoIncrement
	}
	return def
}

func (c *MySQLClient) buildColumnDefinitionsForRows(columns []string, rows mysqlColumnTypeHintProvider) []mysqlColumnDefinition {
	defs := make([]mysqlColumnDefinition, len(columns))
	var hints []string
	if rows != nil {
		hints = wireTypeHints(rows)
	}
	for i, colName := range columns {
		def := defaultMySQLColumnDefinition(colName)
		if i < len(hints) && hints[i] != "" {
			def.typ, def.charset, def.length, def.decimals, def.flags = mysqlColumnTypeForSQL(hints[i])
		}
		defs[i] = def
	}
	c.applyColumnOrigins(defs, rows)
	return defs
}

// intDisplayLength is MySQL's column length of an integer type: its
// signed width, one less without the sign.
func intDisplayLength(signed uint32, unsigned uint16) uint32 {
	if unsigned != 0 {
		return signed - 1
	}
	return signed
}

func mysqlColumnTypeForSQL(sqlType string) (byte, uint16, uint32, byte, uint16) {
	normalized := strings.ToUpper(strings.TrimSpace(sqlType))
	if idx := strings.IndexAny(normalized, " ("); idx >= 0 {
		normalized = normalized[:idx]
	}

	var unsigned uint16
	if strings.Contains(strings.ToUpper(sqlType), "UNSIGNED") {
		unsigned = mysqlColumnFlagUnsigned
	}
	switch normalized {
	case "NULL":
		// A bare NULL select item (#89): MySQL's NULL type, binary,
		// length 0 (`mysql --column-type-info`: "Type: NULL Collation:
		// binary (63) Length: 0 ... Flags: BINARY NUM", NUM set by the
		// client library).
		return MySQLTypeNull, mysqlCharsetBinary, 0, 0, mysqlColumnFlagBinary
	case "YEAR":
		if unsigned != 0 {
			// MIN/MAX of YEAR(d): a YEAR without ZEROFILL (0 is 0).
			return MySQLTypeYear, mysqlCharsetBinary, 4, 0, mysqlColumnFlagUnsigned
		}
		return MySQLTypeYear, mysqlCharsetBinary, 4, 0, mysqlColumnFlagUnsigned | mysqlColumnFlagZerofill
	case "BOOL", "BOOLEAN":
		return MySQLTypeTiny, mysqlCharsetBinary, 1, 0, 0
	case "TINYINT":
		if n, ok := typeLengthArg(sqlType); ok && n == 1 {
			return MySQLTypeTiny, mysqlCharsetBinary, 1, 0, unsigned // TINYINT(1), BOOLEAN
		}
		return MySQLTypeTiny, mysqlCharsetBinary, intWidth(sqlType, 4, unsigned), 0, unsigned
	case "SMALLINT":
		return MySQLTypeShort, mysqlCharsetBinary, intWidth(sqlType, 6, unsigned), 0, unsigned
	case "MEDIUMINT", "INT3":
		return MySQLTypeInt24, mysqlCharsetBinary, intWidth(sqlType, 9, unsigned), 0, unsigned
	case "INT", "INT4", "INTEGER", "SERIAL":
		return MySQLTypeLong, mysqlCharsetBinary, intWidth(sqlType, 11, unsigned), 0, unsigned
	case "BIGINT", "INT8", "BIGSERIAL":
		// BIGINT UNSIGNED: values past 2^63 read as negative without the
		// flag (binary results carry the two's-complement bits). BIGINT(n)
		// is a system variable's length (1 for a switch, else 21).
		if n, ok := typeLengthArg(sqlType); ok {
			return MySQLTypeLongLong, mysqlCharsetBinary, n, 0, unsigned
		}
		return MySQLTypeLongLong, mysqlCharsetBinary, 20, 0, unsigned
	case "FLOAT", "REAL", "DOUBLE":
		// FLOAT(M,D)/DOUBLE(M,D) have D fixed decimals, which text results
		// write out ("10.50000000", textFloatScales); 31 means not fixed.
		typ, length := MySQLTypeDouble, uint32(22)
		if normalized != "DOUBLE" {
			typ, length = MySQLTypeFloat, 12
		}
		decimals := byte(31)
		if m, d, ok := floatPrecisionScale(sqlType); ok {
			length, decimals = uint32(m), byte(d)
		}
		return typ, mysqlCharsetBinary, length, decimals, 0
	case "DECIMAL", "NUMERIC":
		precision, scale := decimalPrecisionScale(sqlType)
		length := uint32(precision) + 1 // the sign
		if scale > 0 {
			length++ // the point
		}
		return MySQLTypeNewDecimal, mysqlCharsetBinary, length, byte(scale), 0
	case "DATE":
		return MySQLTypeDate, mysqlCharsetBinary, 10, 0, 0
	case "DATETIME":
		fsp := temporalPrecision(sqlType)
		return MySQLTypeDateTime, mysqlCharsetBinary, temporalLength(19, fsp), fsp, 0
	case "TIMESTAMP":
		fsp := temporalPrecision(sqlType)
		return MySQLTypeTimestamp, mysqlCharsetBinary, temporalLength(19, fsp), fsp, 0
	case "TIME":
		fsp := temporalPrecision(sqlType)
		return MySQLTypeTime, mysqlCharsetBinary, temporalLength(10, fsp), fsp, 0
	case "JSON":
		return MySQLTypeJSON, mysqlCharsetUTF8GeneralCI, 4294967295, 0, 0
	case "VARCHAR", "CHAR":
		// Declared character columns (declaredHint): the length is in
		// bytes, four a character.
		typ := MySQLTypeVarString
		if normalized == "CHAR" {
			typ = MySQLTypeString
		}
		chars := uint32(1)
		if n, ok := typeLengthArg(sqlType); ok {
			chars = n
		}
		return typ, mysqlCharsetUTF8GeneralCI, chars * 4, 0, 0
	case "MEDIUMTEXTHOLDER":
		// MEDIUMTEXTHOLDER(n): a prepared set operation's text column of
		// n characters holding a string function's MEDIUM_BLOB result.
		n, _ := typeLengthArg(sqlType)
		return MySQLTypeMediumBlob, mysqlCharsetUTF8GeneralCI, blobResultLength(uint64(n)*4, 4), 0, mysqlColumnFlagBlob
	case "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "DECLTEXT":
		// Declared TEXT columns go out as MySQL's BLOB type with a text
		// character set and their limit in bytes ("DECLTEXT" is a declared
		// TEXT: a plain "TEXT" hint is any string value).
		// MySQL sends a text BLOB's byte limit times the result character
		// set's longest character, past 2^32-1 capped (utf8mb4: TEXT
		// 262,140, LONGTEXT 4,294,967,295; resultConversionFor rescales).
		limits := map[string]uint64{"TINYTEXT": 255, "DECLTEXT": 65535, "MEDIUMTEXT": 16777215, "LONGTEXT": 4294967295}
		bytes := limits[normalized]
		if n, ok := typeLengthArg(sqlType); ok && normalized == "LONGTEXT" {
			// LONGTEXT(n): a string function's result of n characters,
			// n * 4 bytes (UPPER(text_col) is 262,140 bytes: 1,048,560
			// in utf8mb4 results, as MySQL sends it).
			bytes = uint64(n) * 4
		}
		return MySQLTypeBlob, mysqlCharsetUTF8GeneralCI, blobResultLength(bytes, 4), 0, mysqlColumnFlagBlob
	case "ENUM", "SET", "ENUMHOLDER", "SETHOLDER":
		// ENUM(n)/SET(n), n the longest member: MySQL's STRING type with
		// the ENUM or SET flag. ENUMHOLDER/SETHOLDER are a set operation
		// column of an ENUM/SET beside NULLs in a prepare: MySQL's type
		// holder reports the ENUM/SET type itself.
		flag := mysqlColumnFlagEnum
		typ := MySQLTypeString
		switch normalized {
		case "SET":
			flag = mysqlColumnFlagSet
		case "ENUMHOLDER":
			typ = MySQLTypeEnum
		case "SETHOLDER":
			flag, typ = mysqlColumnFlagSet, MySQLTypeSet
		}
		chars := uint32(1)
		if n, ok := typeLengthArg(sqlType); ok {
			chars = n
		}
		return typ, mysqlCharsetUTF8GeneralCI, chars * 4, 0, flag
	case "BIT":
		// Length is the number of bits; values go out as big-endian bytes
		// (formatDecimals, bitWidthScale).
		return MySQLTypeBit, mysqlCharsetBinary, uint32(bitColumnBits(sqlType)), 0, mysqlColumnFlagUnsigned
	case "VARBINARY", "BINARY":
		// (VAR)STRING with the binary character set and n bytes, as MySQL
		// describes VARBINARY(n)/BINARY(n) (drivers read them as bytes).
		typ := MySQLTypeVarString
		if normalized == "BINARY" {
			typ = MySQLTypeString
		}
		if n, ok := typeLengthArg(sqlType); ok {
			return typ, mysqlCharsetBinary, n, 0, mysqlColumnFlagBinary
		}
		return MySQLTypeBlob, mysqlCharsetBinary, 65535, 0, mysqlColumnFlagBlob | mysqlColumnFlagBinary
	case "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING",
		"MULTIPOLYGON", "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		// MySQL's GEOMETRY type: binary, the longest blob's length; a
		// table column also carries the BLOB flag (applyColumnOrigins
		// clears it for expressions).
		return MySQLTypeGeometry, mysqlCharsetBinary, 4294967295, 0, mysqlColumnFlagBlob | mysqlColumnFlagBinary
	case "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "BYTEA":
		limits := map[string]uint32{"TINYBLOB": 255, "MEDIUMBLOB": 16777215, "LONGBLOB": 4294967295}
		length, ok := limits[normalized]
		if !ok {
			length = 65535
		}
		if n, known := typeLengthArg(sqlType); known && normalized == "LONGBLOB" {
			length = n // a binary string function's bytes: CONCAT(blob_col, 'x') is 65,539
		}
		return MySQLTypeBlob, mysqlCharsetBinary, length, 0, mysqlColumnFlagBlob | mysqlColumnFlagBinary
	default:
		return MySQLTypeVarString, mysqlCharsetUTF8GeneralCI, 65535, 0, 0
	}
}

// typeLengthArg reads the n of TYPE(n).
func typeLengthArg(sqlType string) (uint32, bool) {
	_, args, ok := strings.Cut(sqlType, "(")
	if !ok {
		return 0, false
	}
	args, _, _ = strings.Cut(args, ")") // TINYINT(1) UNSIGNED
	n, err := strconv.Atoi(strings.TrimSpace(args))
	if err != nil || n < 0 {
		return 0, false
	}
	return uint32(n), true
}

// temporalPrecision returns the fractional-second digits of a type such
// as DATETIME(6), which clients use to format values.
func temporalPrecision(sqlType string) byte {
	_, args, ok := strings.Cut(sqlType, "(")
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(args), ")")))
	if err != nil || n < 0 || n > 6 {
		return 0
	}
	return byte(n)
}

// temporalLength is a temporal column's display length with fsp digits.
func temporalLength(base uint32, fsp byte) uint32 {
	if fsp == 0 {
		return base
	}
	return base + 1 + uint32(fsp)
}

func mysqlValueString(row []interface{}, idx int) string {
	if idx < 0 || idx >= len(row) || row[idx] == nil {
		return ""
	}
	return fmt.Sprintf("%v", row[idx])
}

func (c *MySQLClient) buildColumnDefPacketWithDefinition(def mysqlColumnDefinition) []byte {
	var pkt []byte
	tableName := c.resultText(sanitizeMySQLMetadataName(def.table))
	orgTableName := c.resultText(sanitizeMySQLMetadataName(def.orgTable))
	columnName := c.resultText(sanitizeMySQLMetadataName(def.name))
	orgColumnName := c.resultText(sanitizeMySQLMetadataName(def.orgName))

	// catalog (lenenc_str) - "def"
	pkt = appendLenEncString(pkt, "def")
	// schema (lenenc_str): the database of a column read from a table
	pkt = appendLenEncString(pkt, sanitizeMySQLMetadataName(def.schema))
	// table (lenenc_str)
	pkt = appendLenEncString(pkt, tableName)
	// org_table (lenenc_str)
	pkt = appendLenEncString(pkt, orgTableName)
	// name (lenenc_str)
	pkt = appendLenEncString(pkt, columnName)
	// org_name (lenenc_str)
	pkt = appendLenEncString(pkt, orgColumnName)

	// length of fixed-length fields [0c]
	pkt = append(pkt, 0x0c)

	// character set
	pkt = appendUint16LE(pkt, def.charset)

	// column length (4 bytes)
	pkt = appendUint32LE(pkt, def.length)

	// column type
	pkt = append(pkt, def.typ)

	// flags (2 bytes)
	pkt = appendUint16LE(pkt, def.flags)

	// decimals
	pkt = append(pkt, def.decimals)

	// filler (2 bytes)
	pkt = append(pkt, 0x00, 0x00)

	return pkt
}

func sanitizeMySQLMetadataName(name string) string {
	if name == "" {
		return ""
	}
	if len(name) > maxMySQLIdentifierBytes {
		name = name[:maxMySQLIdentifierBytes]
	}
	if strings.IndexFunc(name, func(r rune) bool {
		return r == 0 || r < 0x20 || r == 0x7f
	}) == -1 {
		return name
	}

	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		if r == 0 || r < 0x20 || r == 0x7f {
			b.WriteByte('?')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// buildRowPacket builds a row data packet (text protocol)
func (c *MySQLClient) buildRowPacket(row []interface{}) []byte {
	var pkt []byte
	for _, val := range row {
		if val == nil {
			pkt = append(pkt, 0xfb) // NULL
		} else {
			pkt = appendLenEncString(pkt, valueToWireString(val))
		}
	}
	return pkt
}

// valueToWireString converts a value to its string representation for the MySQL
// wire protocol. Uses strconv for common numeric types to avoid fmt.Sprintf
// reflection overhead.
func valueToWireString(v interface{}) string {
	switch val := v.(type) {
	case string:
		return val
	case []byte:
		return string(val)
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case float64:
		return query.MySQLDoubleText(val)
	case bool:
		if val {
			return "1"
		}
		return "0"
	case time.Time:
		return val.Format("2006-01-02 15:04:05")
	default:
		return catalog.ValueToStringKey(val)
	}
}

// sendEOFPacket sends an EOF packet
func (c *MySQLClient) sendEOFPacket(seq byte) error {
	return c.sendEOFPacketWithStatus(seq, c.statusFlags())
}

// statusFlags returns the connection's server status: autocommit as the
// session has it, and whether a transaction is open. Clients read them
// (PyMySQL's autocommit, Connector/J's local transaction state). Call it
// on the connection's goroutine, which holds its transaction.
func (c *MySQLClient) statusFlags() uint16 {
	var status uint16
	if c.session == nil || c.session.Autocommit() {
		status |= MySQLServerStatusAutocommit
	}
	if c.server != nil && c.engineDB() != nil && c.engineDB().InTransaction() {
		status |= MySQLServerStatusInTrans
	}
	if c.moreResults {
		status |= MySQLServerStatusMoreResultsExists
	}
	if c.session != nil && c.session.NoBackslashEscapes() {
		// Clients escape quotes by doubling them (mysql_real_escape_string).
		status |= mysqlServerStatusNoBackslashEscapes
	}
	return status
}

func (c *MySQLClient) sendEOFPacketWithStatus(seq byte, status uint16) error {
	if c.deprecatesEOF() {
		// Under CLIENT_DEPRECATE_EOF, terminating EOF packets become 0xfe OK
		// packets: header(0xfe), affected_rows(0), last_insert_id(0), status(2), warnings(2).
		pkt := []byte{0xfe, 0x00, 0x00}
		pkt = appendUint16LE(pkt, status)
		pkt = appendUint16LE(pkt, c.warningCount())
		return c.writePacket(pkt, seq)
	}
	pkt := []byte{0xfe} // EOF marker
	pkt = appendUint16LE(pkt, c.warningCount())
	pkt = appendUint16LE(pkt, status)
	return c.writePacket(pkt, seq)
}

// appendLenEncString appends a length-encoded string to dst.
func appendLenEncString(dst []byte, s string) []byte {
	dst = appendLenEncInt(dst, uint64(len(s)))
	return append(dst, s...)
}

// writePacket writes a MySQL protocol packet
// mysqlOutputFlushBytes is the size at which batched response packets are
// written out before the command ends.
const mysqlOutputFlushBytes = 64 << 10

// flushOutput writes the batched response packets.
func (c *MySQLClient) flushOutput() error {
	if len(c.out) == 0 {
		return nil
	}
	out := c.out
	c.out = c.out[:0]
	if cap(c.out) > 4*mysqlOutputFlushBytes {
		c.out = nil // do not keep a large result's buffer per connection
	}
	if c.conn == nil {
		return errors.New("mysql client connection is nil")
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(mysqlWriteTimeout)); err != nil {
		return err
	}
	return c.writeWireBytes(out)
}

func (c *MySQLClient) writePacket(data []byte, sequence byte) error {
	if c.conn == nil {
		return errors.New("mysql client connection is nil")
	}
	if c.batchWrites {
		return c.batchPacket(data, sequence)
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(mysqlWriteTimeout)); err != nil {
		return err
	}

	offset := 0
	seq := sequence
	for {
		chunkLen := len(data) - offset
		if chunkLen > maxMySQLPayloadSize {
			chunkLen = maxMySQLPayloadSize
		}

		// Packet header: 3 bytes length + 1 byte sequence.
		var header [4]byte
		binary.LittleEndian.PutUint32(header[:], mysqlPacketLength(chunkLen))
		header[3] = seq

		if c.compressEnabled {
			frame := make([]byte, 4+chunkLen)
			copy(frame[:4], header[:])
			if chunkLen > 0 {
				copy(frame[4:], data[offset:offset+chunkLen])
			}
			if err := c.writeWireBytes(frame); err != nil {
				return err
			}
		} else {
			if _, err := writeMySQLFull(c.conn, header[:]); err != nil {
				return err
			}
			if chunkLen > 0 {
				if _, err := writeMySQLFull(c.conn, data[offset:offset+chunkLen]); err != nil {
					return err
				}
			}
		}

		offset += chunkLen
		if offset >= len(data) {
			if chunkLen == maxMySQLPayloadSize {
				seq++
				if err := c.writeEmptyPacket(seq); err != nil {
					return err
				}
			}
			return nil
		}
		seq++
	}
}

// batchPacket appends a packet (split like writePacket) to the output
// batch, writing the batch out once it is large.
func (c *MySQLClient) batchPacket(data []byte, sequence byte) error {
	offset := 0
	seq := sequence
	for {
		chunkLen := min(len(data)-offset, maxMySQLPayloadSize)
		var header [4]byte
		binary.LittleEndian.PutUint32(header[:], mysqlPacketLength(chunkLen))
		header[3] = seq
		c.out = append(c.out, header[:]...)
		c.out = append(c.out, data[offset:offset+chunkLen]...)
		if len(c.out) >= mysqlOutputFlushBytes {
			if err := c.flushOutput(); err != nil {
				return err
			}
		}
		offset += chunkLen
		if offset >= len(data) {
			if chunkLen == maxMySQLPayloadSize {
				return c.writeEmptyPacket(seq + 1)
			}
			return nil
		}
		seq++
	}
}

func (c *MySQLClient) writeEmptyPacket(sequence byte) error {
	var header [4]byte
	header[3] = sequence
	if c.batchWrites {
		c.out = append(c.out, header[:]...)
		return nil
	}
	return c.writeWireBytes(header[:])
}

func writeMySQLFull(writer io.Writer, data []byte) (int, error) {
	n, err := writer.Write(data)
	if err != nil {
		return n, err
	}
	if n != len(data) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

// sendOKPacket sends an OK packet
func (c *MySQLClient) sendOKPacket(affectedRows, lastInsertID uint64) error {
	return c.sendOKPacketInfo(affectedRows, lastInsertID, "")
}

// sendOKPacketInfo sends an OK packet with an info message, which MySQL
// gives an UPDATE ("Rows matched: 2  Changed: 1  Warnings: 0"; mysql2 reads
// changedRows from it).
func (c *MySQLClient) sendOKPacketInfo(affectedRows, lastInsertID uint64, info string) error {
	trackPayload := c.consumeSessionTrackPayload()
	pkt := c.buildOKPacketWithStatus(affectedRows, lastInsertID, len(trackPayload) > 0)
	if len(trackPayload) > 0 {
		// MySQL 8.x OK packet with CLIENT_SESSION_TRACK + SERVER_SESSION_STATE_CHANGED:
		// always write length-encoded info (empty string if none), followed by
		// length-encoded session_state_changes.
		pkt = appendLenEncString(pkt, info)
		pkt = appendLenEncBytes(pkt, trackPayload)
	} else if info != "" {
		// MySQL's net_send_ok writes the info as a length-encoded string
		// with or without CLIENT_SESSION_TRACK (Connector/J reads it so).
		pkt = appendLenEncString(pkt, info)
	}
	seq := c.sequence + 1
	c.sequence = seq
	return c.writePacket(pkt, seq)
}

// updateInfo is the OK packet info of an UPDATE result, or of a
// statement MySQL reports records for (multi-row INSERT, INSERT ... SELECT,
// ALTER TABLE, CREATE TABLE ... SELECT).
func (c *MySQLClient) updateInfo(result engine.Result) string {
	if records, duplicates, ok := result.RecordsInfo(); ok {
		return fmt.Sprintf("Records: %d  Duplicates: %d  Warnings: %d", records, duplicates, c.warningCount())
	}
	if m := result.Message(); m != "" {
		return m // PREPARE's "Statement prepared"
	}
	if !result.IsUpdate() {
		return ""
	}
	return fmt.Sprintf("Rows matched: %d  Changed: %d  Warnings: %d", result.RowsAffected, result.ChangedRows(), c.warningCount())
}

func (c *MySQLClient) buildOKPacketWithStatus(affectedRows, lastInsertID uint64, sessionStateChanged bool) []byte {
	pkt := make([]byte, 0, 32)
	pkt = append(pkt, 0x00)
	pkt = appendLenEncInt(pkt, affectedRows)
	pkt = appendLenEncInt(pkt, lastInsertID)
	status := c.statusFlags()
	if sessionStateChanged {
		status |= mysqlServerSessionStateChanged
	}
	pkt = appendUint16LE(pkt, status)
	pkt = appendUint16LE(pkt, c.warningCount())
	return pkt
}

// warningCount is the last statement's condition count for OK and EOF
// packets (MySQL's warning_count, at most 65535).
func (c *MySQLClient) warningCount() uint16 {
	if c.session == nil {
		return 0
	}
	n := c.session.WarningCount()
	if n > 0xffff {
		n = 0xffff
	}
	return uint16(n)
}

// sendErrorPacket sends an error packet
func (c *MySQLClient) sendErrorPacket(code uint16, message string) error {
	return c.sendErrorPacketState(code, "", message)
}

// sendErrorPacketState sends an error with the given SQLSTATE ("" for the
// code's own).
func (c *MySQLClient) sendErrorPacketState(code uint16, sqlState, message string) error {
	if code == 0 {
		code = mysqlErrUnknown
	}
	if len(sqlState) != 5 {
		sqlState = mysqlSQLState(code)
	}
	c.errorSent = true
	pkt := make([]byte, 0, 128)

	// Header 0xff
	pkt = append(pkt, 0xff)

	// Error code
	pkt = appendUint16LE(pkt, code)

	// SQL state marker
	pkt = append(pkt, '#')

	// SQL state (5 bytes)
	pkt = append(pkt, sqlState...)

	// Error message, in character_set_results
	pkt = append(pkt, c.resultText(message)...)

	// The error packet is the response to the current command and must continue
	// its sequence (command seq + 1); sending seq 0 violates the protocol and
	// trips a "sequence number" warning/failure on strict clients.
	seq := c.sequence + 1
	c.sequence = seq
	return c.writePacket(pkt, seq)
}

// readLenEncInt reads a length-encoded integer.
func readLenEncInt(data []byte) (uint64, int) {
	if len(data) == 0 {
		return 0, 0
	}

	switch data[0] {
	case 0xfb:
		return 0, 1 // NULL
	case 0xfc:
		if len(data) < 3 {
			return 0, 0
		}
		return uint64(data[1]) | uint64(data[2])<<8, 3
	case 0xfd:
		if len(data) < 4 {
			return 0, 0
		}
		return uint64(data[1]) | uint64(data[2])<<8 | uint64(data[3])<<16, 4
	case 0xfe:
		if len(data) < 9 {
			return 0, 0
		}
		return binary.LittleEndian.Uint64(data[1:9]), 9
	default:
		return uint64(data[0]), 1
	}
}

// appendLenEncInt appends a length-encoded integer to dst and returns the extended slice.
// Avoids allocation for all but the largest values (>= 2^24).
func appendLenEncInt(dst []byte, value uint64) []byte {
	switch {
	case value < 251:
		return append(dst, mysqlByte(value))
	case value < 1<<16:
		return append(dst, 0xfc, mysqlByte(value), mysqlByte(value>>8))
	case value < 1<<24:
		return append(dst, 0xfd, mysqlByte(value), mysqlByte(value>>8), mysqlByte(value>>16))
	default:
		buf := make([]byte, 9)
		buf[0] = 0xfe
		binary.LittleEndian.PutUint64(buf[1:], value)
		return append(dst, buf...)
	}
}

// hasPrefixIgnoreCase reports whether s starts with prefix, case-insensitively.
func hasPrefixIgnoreCase(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// preparedStmt holds server-side prepared statement state.
type preparedStmt struct {
	id            uint32
	sql           string
	numParams     int
	numColumns    int
	paramTypes    []byte
	paramUnsigned []bool
	longData      map[int][]byte
	cursor        *stmtCursor
}

type stmtCursor struct {
	rows     *engine.Rows
	colTypes []byte
	scales   []int  // decimalScales of the columns
	jsonCols []bool // jsonColumns of the columns
	// jsonStringCols are the JSON extraction columns (Rows.JSONStringColumns).
	jsonStringCols []bool
	conv           *resultConversion // values sent in character_set_results
	pending        []interface{}
}

func (c *MySQLClient) getStmtMap() map[uint32]*preparedStmt {
	if c.stmts == nil {
		c.stmts = make(map[uint32]*preparedStmt)
	}
	return c.stmts
}

func countPreparedParams(sql string) int {
	tokens, err := query.Tokenize(sql)
	if err != nil {
		// Fallback: count ? marks outside single/double/backtick quotes.
		// Only used when tokenizer fails; quote handling must stay in sync
		// with the tokenizer quote recognition.
		var count int
		var quote rune
		escaped := false
		for _, ch := range sql {
			if quote != 0 {
				if escaped {
					escaped = false
					continue
				}
				if ch == '\\' {
					escaped = true
					continue
				}
				if ch == quote {
					quote = 0
				}
				continue
			}
			switch ch {
			case '\'', '"', '`':
				quote = ch
			case '?':
				count++
			}
		}
		return count
	}

	count := 0
	for _, tok := range tokens {
		if tok.Type == query.TokenQuestion {
			count++
		}
	}
	return count
}

func (c *MySQLClient) handleStmtPrepare(sql string) error {
	if len(sql) > c.server.maxPacket() {
		return c.sendErrorPacket(1153, "query too large: it exceeds max_allowed_packet")
	}
	sql = strings.TrimSpace(sql)
	// Deny preparation of statements the user may not execute BEFORE validating
	// SQL or probing metadata so unauthorized users cannot probe schema details.
	if err := c.authorizeStatement(sql); err != nil {
		return c.sendErrorPacket(mysqlErrAccessDenied, sanitizeMySQLError(err))
	}

	ctx, cancel := c.queryContext()
	defer cancel()

	cached := c.prepCacheLookup(sql)
	if cached == nil {
		if err := c.engineDB().ValidateSQLForSession(ctx, sql); err != nil {
			return c.sendEngineError(err)
		}
	}
	numParams := countPreparedParams(sql)
	if numParams > maxMySQLPreparedParams {
		return c.sendErrorPacket(1390, "Prepared statement contains too many placeholders")
	}
	if len(c.getStmtMap()) >= maxMySQLPreparedStmts {
		return c.sendErrorPacket(1461, fmt.Sprintf("Can't create more than max_prepared_stmt_count statements (current value: %d)", maxMySQLPreparedStmts))
	}

	var numColumns int
	var columnDefs []mysqlColumnDefinition
	if cached != nil {
		columnDefs, numColumns = cached.columnDefs, cached.numColumns
	} else {
		version := c.engineDB().SchemaVersion()
		rows, err := c.engineDB().PrepareColumns(ctx, sql, numParams)
		if err == nil {
			columnDefs = c.buildBinaryColumnDefinitions(rows.Columns(), wireTypeHints(rows))
			c.applyColumnOrigins(columnDefs, rows)
			numColumns = len(columnDefs)
			if err := rows.Close(); err != nil {
				return err
			}
			c.prepCacheStore(sql, version, columnDefs, numColumns)
		} else if isReadStatement(sql) {
			return c.sendEngineError(err)
		}
	}

	c.nextStmtID++
	stmtID := c.nextStmtID
	stmt := &preparedStmt{
		id:         stmtID,
		sql:        sql,
		numParams:  numParams,
		numColumns: numColumns,
	}
	c.getStmtMap()[stmtID] = stmt

	pkt := make([]byte, 0, 64)
	pkt = append(pkt, 0x00)
	pkt = appendUint32LE(pkt, stmtID)
	columnCount, err := mysqlUint16(numColumns, "prepared statement column count")
	if err != nil {
		return err
	}
	pkt = appendUint16LE(pkt, columnCount)
	paramCount, err := mysqlUint16(numParams, "prepared statement parameter count")
	if err != nil {
		return err
	}
	pkt = appendUint16LE(pkt, paramCount)
	pkt = append(pkt, 0x00)
	pkt = append(pkt, 0x00, 0x00)

	seq := c.sequence + 1
	if err := c.writePacket(pkt, seq); err != nil {
		return err
	}
	seq++

	for i := 0; i < numParams; i++ {
		paramPkt := c.buildColumnDefPacket(fmt.Sprintf("param%d", i+1))
		if err := c.writePacket(paramPkt, seq); err != nil {
			return err
		}
		seq++
	}
	if numParams > 0 && !c.deprecatesEOF() {
		if err := c.sendEOFPacket(seq); err != nil {
			return err
		}
		seq++
	}

	// The cached definitions are the engine's (utf8mb4_general_ci text);
	// the response names character_set_results' collation and lengths, as
	// a result set's does.
	sentDefs := append([]mysqlColumnDefinition(nil), columnDefs...)
	c.resultConversionFor(sentDefs)
	for i := 0; i < numColumns; i++ {
		var colPkt []byte
		if i < len(sentDefs) {
			colPkt = c.buildColumnDefPacketWithDefinition(sentDefs[i])
		} else {
			colPkt = c.buildColumnDefPacket(fmt.Sprintf("col%d", i))
		}
		if err := c.writePacket(colPkt, seq); err != nil {
			return err
		}
		seq++
	}
	if numColumns > 0 && !c.deprecatesEOF() {
		if err := c.sendEOFPacket(seq); err != nil {
			return err
		}
	}

	return nil
}

func (s *preparedStmt) parseExecuteArgs(data []byte) ([]interface{}, error) {
	offset := 9 // statement id + flags + iteration count

	// MySQL 8.0+ clients may set PARAMETER_COUNT_AVAILABLE (0x08) in flags
	// and prefix the parameter section with a length-encoded parameter count.
	if len(data) > offset && data[4]&0x08 != 0 {
		paramCount, n := readLenEncInt(data[offset:])
		if n == 0 {
			return nil, errors.New("malformed COM_STMT_EXECUTE parameter count")
		}
		if int(paramCount) != s.numParams {
			return nil, fmt.Errorf("COM_STMT_EXECUTE parameter count mismatch: got %d, expected %d", paramCount, s.numParams)
		}
		offset += n
	}

	if s.numParams == 0 {
		return nil, nil
	}

	nullBitmapLen := (s.numParams + 7) / 8
	if len(data) < offset+nullBitmapLen+1 {
		return nil, errors.New("malformed COM_STMT_EXECUTE parameters")
	}

	nullBitmap := data[offset : offset+nullBitmapLen]
	offset += nullBitmapLen
	newParamsBound := data[offset]
	offset++

	if newParamsBound != 0 {
		if len(data) < offset+s.numParams*2 {
			return nil, errors.New("malformed COM_STMT_EXECUTE parameter types")
		}
		s.paramTypes = make([]byte, s.numParams)
		s.paramUnsigned = make([]bool, s.numParams)
		for i := 0; i < s.numParams; i++ {
			s.paramTypes[i] = data[offset]
			s.paramUnsigned[i] = data[offset+1]&0x80 != 0
			offset += 2
		}
	} else if len(s.paramTypes) != s.numParams {
		return nil, errors.New("COM_STMT_EXECUTE missing parameter types")
	}

	args := make([]interface{}, s.numParams)
	for i := 0; i < s.numParams; i++ {
		if nullBitmap[i/8]&(1<<uint(i%8)) != 0 {
			args[i] = nil
			continue
		}
		if len(s.longData[i]) > 0 {
			args[i] = string(s.longData[i])
			continue
		}
		value, next, err := readStmtExecuteValue(data, offset, s.paramTypes[i], s.paramUnsigned[i])
		if err != nil {
			return nil, err
		}
		args[i] = value
		offset = next
	}
	return args, nil
}

// clearLongData drops all buffered long-data for the statement and returns the
// number of bytes freed so the connection-level total can be decremented.
func (s *preparedStmt) clearLongData() int {
	freed := 0
	for k, v := range s.longData {
		freed += len(v)
		delete(s.longData, k)
	}
	return freed
}

func (s *preparedStmt) closeCursor() {
	if s.cursor != nil && s.cursor.rows != nil {
		_ = s.cursor.rows.Close()
	}
	s.cursor = nil
}

func readStmtExecuteValue(data []byte, offset int, typ byte, unsigned bool) (interface{}, int, error) {
	switch typ {
	case MySQLTypeNull:
		return nil, offset, nil
	case MySQLTypeTiny:
		if len(data) < offset+1 {
			return nil, offset, errors.New("malformed tinyint parameter")
		}
		if unsigned {
			return uint64(data[offset]), offset + 1, nil
		}
		return int64(int8(data[offset])), offset + 1, nil // #nosec G115 -- MySQL signed parameters are encoded as two's-complement bytes.
	case MySQLTypeShort, MySQLTypeYear:
		if len(data) < offset+2 {
			return nil, offset, errors.New("malformed smallint parameter")
		}
		raw := binary.LittleEndian.Uint16(data[offset:])
		if unsigned {
			return uint64(raw), offset + 2, nil
		}
		return int64(int16(raw)), offset + 2, nil // #nosec G115 -- MySQL signed parameters are encoded as two's-complement bytes.
	case MySQLTypeLong, MySQLTypeInt24:
		if len(data) < offset+4 {
			return nil, offset, errors.New("malformed integer parameter")
		}
		raw := binary.LittleEndian.Uint32(data[offset:])
		if unsigned {
			return uint64(raw), offset + 4, nil
		}
		return int64(int32(raw)), offset + 4, nil // #nosec G115 -- MySQL signed parameters are encoded as two's-complement bytes.
	case MySQLTypeLongLong:
		if len(data) < offset+8 {
			return nil, offset, errors.New("malformed bigint parameter")
		}
		raw := binary.LittleEndian.Uint64(data[offset:])
		if unsigned {
			return raw, offset + 8, nil
		}
		return int64(raw), offset + 8, nil // #nosec G115 -- MySQL signed parameters are encoded as two's-complement bytes.
	case MySQLTypeFloat:
		if len(data) < offset+4 {
			return nil, offset, errors.New("malformed float parameter")
		}
		raw := binary.LittleEndian.Uint32(data[offset:])
		return float64(math.Float32frombits(raw)), offset + 4, nil
	case MySQLTypeDouble:
		if len(data) < offset+8 {
			return nil, offset, errors.New("malformed double parameter")
		}
		raw := binary.LittleEndian.Uint64(data[offset:])
		return math.Float64frombits(raw), offset + 8, nil
	case MySQLTypeDecimal, MySQLTypeNewDecimal, MySQLTypeBit, MySQLTypeVarchar, MySQLTypeVarString,
		MySQLTypeString, MySQLTypeTinyBlob, MySQLTypeMediumBlob, MySQLTypeLongBlob, MySQLTypeBlob,
		MySQLTypeJSON, MySQLTypeGeometry:
		value, n, err := readStmtExecuteString(data[offset:])
		if err != nil {
			return nil, offset, err
		}
		return value, offset + n, nil
	case MySQLTypeDate, MySQLTypeNewDate:
		value, n, err := readStmtExecuteDate(data[offset:])
		if err != nil {
			return nil, offset, err
		}
		return value, offset + n, nil
	case MySQLTypeDateTime, MySQLTypeTimestamp:
		value, n, err := readStmtExecuteDateTime(data[offset:])
		if err != nil {
			return nil, offset, err
		}
		return value, offset + n, nil
	case MySQLTypeTime:
		value, n, err := readStmtExecuteTime(data[offset:])
		if err != nil {
			return nil, offset, err
		}
		return value, offset + n, nil
	default:
		return nil, offset, fmt.Errorf("unsupported prepared statement parameter type 0x%02x", typ)
	}
}

func readStmtExecuteString(data []byte) (string, int, error) {
	length, n := readLenEncInt(data)
	if n == 0 {
		return "", 0, errors.New("malformed string parameter")
	}
	if length > uint64(len(data)-n) { // #nosec G115 -- len(data)-n is non-negative because n is returned inside data.
		return "", 0, errors.New("string parameter length exceeds packet")
	}
	end := n + int(length) // #nosec G115 -- length is bounded by len(data)-n above.
	return string(data[n:end]), end, nil
}

func readStmtExecuteDate(data []byte) (string, int, error) {
	if len(data) < 1 {
		return "", 0, errors.New("malformed date parameter")
	}
	length := int(data[0])
	if length == 0 {
		return "0000-00-00", 1, nil
	}
	if length != 4 || len(data) < 1+length {
		return "", 0, errors.New("malformed date parameter")
	}
	year := binary.LittleEndian.Uint16(data[1:])
	month := data[3]
	day := data[4]
	return fmt.Sprintf("%04d-%02d-%02d", year, month, day), 1 + length, nil
}

func readStmtExecuteDateTime(data []byte) (string, int, error) {
	if len(data) < 1 {
		return "", 0, errors.New("malformed datetime parameter")
	}
	length := int(data[0])
	if length == 0 {
		return "0000-00-00 00:00:00", 1, nil
	}
	if length != 4 && length != 7 && length != 11 {
		return "", 0, errors.New("malformed datetime parameter")
	}
	if len(data) < 1+length {
		return "", 0, errors.New("malformed datetime parameter")
	}
	year := binary.LittleEndian.Uint16(data[1:])
	month := data[3]
	day := data[4]
	if length == 4 {
		return fmt.Sprintf("%04d-%02d-%02d 00:00:00", year, month, day), 1 + length, nil
	}
	hour := data[5]
	minute := data[6]
	second := data[7]
	if length == 7 {
		return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", year, month, day, hour, minute, second), 1 + length, nil
	}
	micro := binary.LittleEndian.Uint32(data[8:])
	return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%06d", year, month, day, hour, minute, second, micro), 1 + length, nil
}

func readStmtExecuteTime(data []byte) (string, int, error) {
	if len(data) < 1 {
		return "", 0, errors.New("malformed time parameter")
	}
	length := int(data[0])
	if length == 0 {
		return "00:00:00", 1, nil
	}
	if length != 8 && length != 12 {
		return "", 0, errors.New("malformed time parameter")
	}
	if len(data) < 1+length {
		return "", 0, errors.New("malformed time parameter")
	}
	sign := ""
	if data[1] != 0 {
		sign = "-"
	}
	days := binary.LittleEndian.Uint32(data[2:])
	hours := uint64(days)*24 + uint64(data[6])
	minute := data[7]
	second := data[8]
	if length == 8 {
		return fmt.Sprintf("%s%02d:%02d:%02d", sign, hours, minute, second), 1 + length, nil
	}
	micro := binary.LittleEndian.Uint32(data[9:])
	return fmt.Sprintf("%s%02d:%02d:%02d.%06d", sign, hours, minute, second, micro), 1 + length, nil
}

func (c *MySQLClient) handleStmtExecute(data []byte) error {
	if len(data) < 9 {
		return c.sendErrorPacket(1210, "malformed COM_STMT_EXECUTE")
	}

	flags := data[4]
	cursorFlags := flags & 0x07
	// Allow CURSOR_TYPE_NO_CURSOR (0x00), CURSOR_TYPE_READ_ONLY (0x01), and
	// MySQL 8.0+ PARAMETER_COUNT_AVAILABLE (0x08). Reject unsupported cursor
	// flags (FOR_UPDATE 0x02, SCROLLABLE 0x04) and unknown bits.
	if flags&^byte(0x01|0x08) != 0 {
		return c.sendErrorPacket(1210, "prepared statement cursor flags are not supported")
	}

	stmtID := uint32(data[0]) | uint32(data[1])<<8 | uint32(data[2])<<16 | uint32(data[3])<<24
	stmt, ok := c.getStmtMap()[stmtID]
	if !ok {
		return c.sendErrorPacket(1243, fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_execute", stmtID))
	}
	stmt.closeCursor()

	args, err := stmt.parseExecuteArgs(data)
	if err != nil {
		return c.sendErrorPacket(1210, err.Error())
	}
	c.longDataTotal -= stmt.clearLongData()
	c.clientParams(args, stmt.paramTypes)

	// Re-check authorization at execute time: permissions may have changed
	// since COM_STMT_PREPARE, and prepared statements must not become a
	// privilege-check bypass.
	if err := c.authorizeStatement(stmt.sql); err != nil {
		return c.sendErrorPacket(mysqlErrAccessDenied, sanitizeMySQLError(err))
	}

	ctx, cancel := c.queryContext()
	defer cancel()
	defer c.watchClientClose(stmt.sql, cancel)()

	if !isExecOnlyStatement(stmt.sql) {
		// A large SELECT result without a cursor is sent while it is read
		// (binaryRowStreamer).
		qctx := ctx
		var streamer *binaryRowStreamer
		if cursorFlags == 0 {
			streamer = &binaryRowStreamer{c: c}
			qctx = engine.WithRowStreamer(ctx, streamer)
		}
		var rows *engine.Rows
		err := c.execWithGuard(stmt.sql, func() error {
			var qerr error
			rows, qerr = c.engineDB().Query(qctx, stmt.sql, args...)
			return qerr
		})
		if streamer != nil && streamer.w != nil {
			if err != nil {
				switch {
				case errors.Is(err, errResultValueTooLarge):
					return c.sendErrorPacket(0, "result value too large")
				case errors.Is(err, errResultValueMisfit):
					return c.sendErrorPacket(0, errResultValueMisfit.Error())
				}
				return c.sendEngineError(err) // after the rows sent
			}
			defer rows.Close()
			return streamer.w.finish()
		}
		if err == nil {
			if cursorFlags == 0x01 {
				return c.openStmtCursor(stmt, rows)
			}
			defer rows.Close()
			if rows.FromCall() && len(rows.Columns()) > 0 && c.capabilities&mysqlClientMultiResults != 0 {
				return c.sendCallResults(rows, c.sendBinaryResultSetFromRows)
			}
			return c.sendBinaryResultSetFromRows(rows)
		}
		var callErr *engine.CallResultsError
		if errors.As(err, &callErr) {
			return c.sendCallResultsThenError(callErr, c.sendBinaryResultSetFromRows)
		}
		// A read that failed reports its own error, as on the text path: the
		// Exec fallback masked it with "unsupported statement type" (Atlas's
		// information_schema query lacking a column).
		if isReadStatement(stmt.sql) {
			return c.sendEngineError(err)
		}
	}

	var result engine.Result
	err = c.execWithGuard(stmt.sql, func() error {
		var eerr error
		result, eerr = c.engineDB().Exec(ctx, stmt.sql, args...)
		return eerr
	})
	if err != nil {
		return c.sendEngineError(err)
	}

	rowsAffected := uint64(0)
	if n := c.affectedRows(result); n > 0 {
		rowsAffected = uint64(n)
	}
	lastInsertID := uint64(0)
	if id := result.OKInsertID(); id > 0 {
		lastInsertID = uint64(id)
	}
	c.recordBinlogStatement(stmt.sql, rowsAffected)

	return c.sendOKPacketInfo(rowsAffected, lastInsertID, c.updateInfo(result))
}

func (c *MySQLClient) handleStmtSendLongData(data []byte) error {
	if len(data) < 6 {
		return c.sendErrorPacket(1210, "malformed COM_STMT_SEND_LONG_DATA")
	}

	stmtID := binary.LittleEndian.Uint32(data[:4])
	paramID := int(binary.LittleEndian.Uint16(data[4:6]))
	stmt, ok := c.getStmtMap()[stmtID]
	if !ok {
		return c.sendErrorPacket(1243, fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_send_long_data", stmtID))
	}
	if paramID < 0 || paramID >= stmt.numParams {
		return c.sendErrorPacket(1210, "prepared statement long data parameter index out of range")
	}
	if stmt.longData == nil {
		stmt.longData = make(map[int][]byte)
	}
	chunk := data[6:]
	if len(chunk) > maxMySQLLongDataBytes-len(stmt.longData[paramID]) {
		return c.sendErrorPacket(1153, "prepared statement long data too large")
	}
	if len(chunk) > maxConnLongDataBytes-c.longDataTotal {
		return c.sendErrorPacket(0, "prepared statement long data exceeds connection limit")
	}
	stmt.longData[paramID] = append(stmt.longData[paramID], chunk...)
	c.longDataTotal += len(chunk)
	return nil
}

// sendBinaryResultSetFromRows sends a MySQL binary-protocol result set for
// COM_STMT_EXECUTE. Row packets use the binary row header and NULL bitmap
// required by prepared statements. Column metadata remains string-like until
// binary row value encoding is type-aware too.
func (c *MySQLClient) sendBinaryResultSetFromRows(rows *engine.Rows) error {
	if rows == nil {
		return c.sendOKPacket(0, 0)
	}
	columns := rows.Columns()
	if len(columns) == 0 {
		// A zero-column result set is invalid in the MySQL protocol: the
		// column count packet (0x00) collides with an OK packet and crashes
		// clients. Mirror the text-protocol path and respond with an OK packet.
		return c.sendOKPacket(uint64(rows.AffectedRows()), 0)
	}
	w, err := c.beginBinaryResult(rows, wireTypeHints(rows), c.warningCount())
	if err != nil {
		return err
	}
	for rows.Next() {
		row := make([]interface{}, len(columns))
		dest := make([]interface{}, len(columns))
		for i := range dest {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			// Surface the scan failure instead of silently dropping the row
			// (which would return a successful result set with fewer rows than
			// exist). Matches the cursor/FETCH path's error handling.
			return c.sendEngineError(err)
		}
		if err := w.writeRow(row); err != nil {
			if errors.Is(err, errResultValueTooLarge) {
				return c.sendErrorPacket(0, "result value too large")
			}
			return err
		}
	}
	return w.finish()
}

// binaryResultWriter sends a binary-protocol result set: beginBinaryResult
// its column count, definitions and EOF, writeRow each row, finish the
// final EOF. A streamed result (binaryRowStreamer) writes its rows while
// the statement runs and checks that each value fits its column's type.
type binaryResultWriter struct {
	c                        *MySQLClient
	seq                      byte
	defs                     []mysqlColumnDefinition
	colTypes                 []byte
	scales                   []int
	jsonCols, jsonStringCols []bool
	conv                     *resultConversion
	checkFit                 bool
}

// errResultValueMisfit ends a streamed binary result at a value its
// column's binary type cannot carry (the type came from the first rows).
var errResultValueMisfit = errors.New("result value does not fit its column's type")

// beginBinaryResult sends a binary result set's header for rows typed by
// hints; warnings is the count its EOF carries.
func (c *MySQLClient) beginBinaryResult(rows *engine.Rows, hints []string, warnings uint16) (*binaryResultWriter, error) {
	defs := c.buildBinaryColumnDefinitions(rows.Columns(), hints)
	c.applyColumnOrigins(defs, rows)
	w := &binaryResultWriter{
		c:              c,
		defs:           defs,
		colTypes:       columnDefTypes(defs),
		scales:         decimalScales(defs),
		jsonCols:       jsonColumns(defs),
		jsonStringCols: rows.JSONStringColumns(),
		conv:           c.resultConversionFor(defs),
	}
	seq, err := c.sendBinaryResultSetMetadataWarnings(defs, c.statusFlags(), warnings)
	if err != nil {
		return nil, err
	}
	w.seq = seq
	return w, nil
}

// writeRow formats and sends one row (formatting rewrites its values).
func (w *binaryResultWriter) writeRow(row []interface{}) error {
	if mysqlRowValueTooLarge(row) {
		return errResultValueTooLarge
	}
	if w.checkFit {
		for i, v := range row {
			if i < len(w.defs) && !binaryValueFits(v, w.defs[i]) {
				return errResultValueMisfit
			}
		}
	}
	formatDecimals(row, w.scales)
	formatJSONValues(row, w.jsonCols, w.jsonStringCols)
	w.conv.apply(row)
	if err := w.c.writePacket(w.c.buildBinaryRowPacket(row, w.colTypes), w.seq); err != nil {
		return err
	}
	w.c.sequence = w.seq
	w.seq++
	return nil
}

// finish sends the EOF that ends the rows.
func (w *binaryResultWriter) finish() error {
	w.c.sequence = w.seq
	return w.c.sendEOFPacketWithStatus(w.seq, w.c.statusFlags())
}

// binaryRowStreamer sends a large prepared SELECT's result while it is
// read (engine.WithRowStreamer). Its column types come from the first
// rows, so it streams only when every fixed-width column (integers,
// floats, temporal types) is typed by its declared type; other results
// are declined and sent whole. A later value its type still cannot carry
// (an INT column holding a value past 32 bits) ends the result with an
// error rather than being sent wrong.
type binaryRowStreamer struct {
	c *MySQLClient
	w *binaryResultWriter
}

func (s *binaryRowStreamer) StartRows(first *engine.Rows) error {
	hints, declared := first.ColumnTypeHintsDeclared()
	defs := s.c.buildBinaryColumnDefinitions(first.Columns(), hints)
	for i, def := range defs {
		if binaryFixedType(def.typ) && (i >= len(declared) || !declared[i]) {
			return engine.ErrStreamDeclined
		}
	}
	w, err := s.c.beginBinaryResult(first, hints, 0)
	if err != nil {
		return err
	}
	w.checkFit = true
	s.w = w
	return nil
}

func (s *binaryRowStreamer) SendRow(row []interface{}) error {
	// The engine's row views the scan's values: format a copy.
	return s.w.writeRow(append([]interface{}(nil), row...))
}

// binaryFixedType reports whether a binary row writes values of type typ
// in a fixed form (anything else is written as text).
func binaryFixedType(typ byte) bool {
	switch typ {
	case MySQLTypeTiny, MySQLTypeShort, MySQLTypeYear, MySQLTypeLong, MySQLTypeInt24, MySQLTypeLongLong,
		MySQLTypeFloat, MySQLTypeDouble,
		MySQLTypeDate, MySQLTypeNewDate, MySQLTypeDateTime, MySQLTypeTimestamp, MySQLTypeTime:
		return true
	}
	return false
}

// binaryValueFits reports whether appendBinaryValue writes v exactly as a
// value of def's type.
func binaryValueFits(v interface{}, def mysqlColumnDefinition) bool {
	if v == nil {
		return true
	}
	bits := 0
	switch def.typ {
	case MySQLTypeTiny:
		bits = 8
	case MySQLTypeShort, MySQLTypeYear:
		bits = 16
	case MySQLTypeInt24, MySQLTypeLong:
		bits = 32
	case MySQLTypeLongLong:
		switch x := v.(type) {
		case float64:
			return x == math.Trunc(x) && math.Abs(x) < 1<<63
		case float32:
			return float64(x) == math.Trunc(float64(x)) && math.Abs(float64(x)) < 1<<63
		}
		_, ok := binaryInt64(v)
		return ok
	case MySQLTypeFloat, MySQLTypeDouble:
		_, ok := binaryFloat64(v)
		return ok
	default:
		return true // temporal values that do not parse are the zero value, as before
	}
	var n int64
	switch x := v.(type) {
	case uint64:
		if x > math.MaxInt64 {
			return false
		}
		n = int64(x)
	case float64:
		if x != math.Trunc(x) || math.Abs(x) >= 1<<62 {
			return false
		}
		n = int64(x)
	default:
		var ok bool
		if n, ok = binaryInt64(v); !ok {
			return false
		}
	}
	// Signed or unsigned, the column's bytes hold -2^(bits-1) .. 2^bits-1.
	return n >= -(int64(1)<<(bits-1)) && n <= int64(1)<<bits-1
}

func (c *MySQLClient) openStmtCursor(stmt *preparedStmt, rows *engine.Rows) error {
	if rows == nil {
		return c.sendOKPacket(0, 0)
	}
	columns := rows.Columns()
	defs := c.buildBinaryColumnDefinitions(columns, wireTypeHints(rows))
	c.applyColumnOrigins(defs, rows)
	colTypes := columnDefTypes(defs)
	stmt.cursor = &stmtCursor{rows: rows, colTypes: colTypes, scales: decimalScales(defs), jsonCols: jsonColumns(defs),
		jsonStringCols: rows.JSONStringColumns(), conv: c.resultConversionFor(defs)}
	return c.sendBinaryResultSetMetadataOnly(defs, c.statusFlags()|MySQLServerStatusCursorExists)
}

func (c *MySQLClient) sendBinaryResultSetMetadataOnly(defs []mysqlColumnDefinition, status uint16) error {
	_, err := c.sendBinaryResultSetMetadata(defs, status)
	return err
}

func (c *MySQLClient) sendBinaryResultSetMetadata(defs []mysqlColumnDefinition, status uint16) (byte, error) {
	return c.sendBinaryResultSetMetadataWarnings(defs, status, c.warningCount())
}

// sendBinaryResultSetMetadataWarnings sends a binary result's column count,
// definitions and EOF (carrying warnings) and returns the next sequence.
func (c *MySQLClient) sendBinaryResultSetMetadataWarnings(defs []mysqlColumnDefinition, status, warnings uint16) (byte, error) {
	// Continue the command's packet sequence: a CALL sends several result
	// sets in one response (it restarted at 1, "commands out of sync").
	seq := c.sequence + 1
	countPkt := appendLenEncInt(nil, uint64(len(defs)))
	if err := c.writePacket(countPkt, seq); err != nil {
		return 0, err
	}
	seq++

	for _, def := range defs {
		pkt := c.buildColumnDefPacketWithDefinition(def)
		if err := c.writePacket(pkt, seq); err != nil {
			return 0, err
		}
		seq++
	}

	if !c.deprecatesEOF() {
		pkt := []byte{0xfe}
		pkt = appendUint16LE(pkt, warnings)
		pkt = appendUint16LE(pkt, status)
		if err := c.writePacket(pkt, seq); err != nil {
			return 0, err
		}
		// Keep c.sequence current: an error after the header follows it.
		c.sequence = seq
		seq++
	} else if status&MySQLServerStatusCursorExists != 0 {
		// Server-side cursor open ends after metadata without rows: send a 0xfe
		// OK packet carrying SERVER_STATUS_CURSOR_EXISTS.
		pkt := []byte{0xfe, 0x00, 0x00}
		pkt = appendUint16LE(pkt, status)
		pkt = appendUint16LE(pkt, warnings)
		if err := c.writePacket(pkt, seq); err != nil {
			return 0, err
		}
		c.sequence = seq
		seq++
	} else {
		c.sequence = seq - 1
	}
	return seq, nil
}

func (c *MySQLClient) buildBinaryRowPacket(row []interface{}, colTypes []byte) []byte {
	nullBitmapLen := (len(row) + 7 + 2) / 8
	pkt := make([]byte, 1, 1+nullBitmapLen+len(row)*8)
	pkt[0] = 0x00
	nullBitmap := make([]byte, nullBitmapLen)
	var values []byte
	for i, val := range row {
		if val == nil {
			bit := i + 2
			nullBitmap[bit/8] |= 1 << uint(bit%8)
			continue
		}
		typ := MySQLTypeVarString
		if i < len(colTypes) {
			typ = colTypes[i]
		}
		values = appendBinaryValue(values, val, typ)
	}
	pkt = append(pkt, nullBitmap...)
	pkt = append(pkt, values...)
	return pkt
}

// appendBinaryValue encodes a non-NULL value in the MySQL binary result-set
// format for the given column type. Fixed-width numeric types are written in
// their native little-endian form; everything else (strings, blobs, decimals,
// JSON, and the temporal types that the column builder maps to VarString) is
// length-encoded as a string — which is the correct binary encoding for those
// types. The declared column type and this encoding are kept in lock-step by
// buildBinaryColumnDefinitions so a client never misreads a value.
func appendBinaryValue(dst []byte, val interface{}, typ byte) []byte {
	switch typ {
	case MySQLTypeTiny:
		n, _ := binaryInt64(val)
		return append(dst, byte(n)) // #nosec G115 -- MySQL TINYINT is a single byte; wrap modulo 2^8
	case MySQLTypeShort, MySQLTypeYear:
		n, _ := binaryInt64(val)
		return binary.LittleEndian.AppendUint16(dst, uint16(n)) // #nosec G115 -- MySQL SMALLINT wraps modulo 2^16
	case MySQLTypeLong, MySQLTypeInt24:
		n, _ := binaryInt64(val)
		return binary.LittleEndian.AppendUint32(dst, uint32(n)) // #nosec G115 -- MySQL INT wraps modulo 2^32
	case MySQLTypeLongLong:
		n, _ := binaryInt64(val)
		return binary.LittleEndian.AppendUint64(dst, uint64(n)) // #nosec G115 -- two's-complement reinterpretation
	case MySQLTypeFloat:
		f, _ := binaryFloat64(val)
		return binary.LittleEndian.AppendUint32(dst, math.Float32bits(float32(f)))
	case MySQLTypeDouble:
		f, _ := binaryFloat64(val)
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(f))
	case MySQLTypeDate, MySQLTypeNewDate, MySQLTypeDateTime, MySQLTypeTimestamp:
		return appendBinaryDateTime(dst, valueToWireString(val), typ)
	case MySQLTypeTime:
		return appendBinaryTime(dst, valueToWireString(val))
	default:
		return appendLenEncString(dst, valueToWireString(val))
	}
}

// appendBinaryDateTime writes a date or datetime in the binary protocol's
// packed form (length 0, 4, 7 or 11, then year, month, day, hour, minute,
// second, microsecond). A value that does not parse is sent as the zero
// date; result columns are only declared temporal when every value parses.
func appendBinaryDateTime(dst []byte, s string, typ byte) []byte {
	t, ok := parseWireDateTime(s)
	if !ok {
		return append(dst, 0)
	}
	micro := t.Nanosecond() / 1000
	n := byte(4)
	switch {
	case typ == MySQLTypeDate || typ == MySQLTypeNewDate:
	case micro != 0:
		n = 11
	case t.Hour() != 0 || t.Minute() != 0 || t.Second() != 0:
		n = 7
	}
	dst = append(dst, n)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(t.Year())) // #nosec G115 -- parsed years have four digits
	dst = append(dst, byte(t.Month()), byte(t.Day()))
	if n >= 7 {
		dst = append(dst, byte(t.Hour()), byte(t.Minute()), byte(t.Second()))
	}
	if n == 11 {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(micro)) // #nosec G115 -- 0..999999
	}
	return dst
}

// parseWireDateTime parses the date and datetime texts the engine stores.
func parseWireDateTime(s string) (time.Time, bool) {
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999Z07:00", "2006-01-02T15:04:05.999999999", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// appendBinaryTime writes a TIME ([-]HHH:MM:SS[.ffffff]) in packed form:
// length 0, 8 or 12, then sign, days, hours, minutes, seconds,
// microseconds.
func appendBinaryTime(dst []byte, s string) []byte {
	neg, days, h, m, sec, micro, ok := parseWireTime(s)
	if !ok || (days == 0 && h == 0 && m == 0 && sec == 0 && micro == 0) {
		return append(dst, 0)
	}
	n := byte(8)
	if micro != 0 {
		n = 12
	}
	dst = append(dst, n)
	if neg {
		dst = append(dst, 1)
	} else {
		dst = append(dst, 0)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(days)) // #nosec G115 -- bounded by the parser
	dst = append(dst, byte(h), byte(m), byte(sec))            // #nosec G115 -- 0..59 / 0..23
	if n == 12 {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(micro)) // #nosec G115 -- 0..999999
	}
	return dst
}

// parseWireTime parses [-]H...H:MM:SS[.f...].
func parseWireTime(s string) (neg bool, days, h, m, sec, micro int, ok bool) {
	if strings.HasPrefix(s, "-") {
		neg, s = true, s[1:]
	}
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return false, 0, 0, 0, 0, 0, false
	}
	hours, err1 := strconv.Atoi(parts[0])
	minutes, err2 := strconv.Atoi(parts[1])
	secText, frac, _ := strings.Cut(parts[2], ".")
	seconds, err3 := strconv.Atoi(secText)
	if err1 != nil || err2 != nil || err3 != nil || hours < 0 || hours > 838 || minutes > 59 || seconds > 59 || minutes < 0 || seconds < 0 {
		return false, 0, 0, 0, 0, 0, false
	}
	if frac != "" {
		frac = (frac + "000000")[:6]
		if micro, err1 = strconv.Atoi(frac); err1 != nil {
			return false, 0, 0, 0, 0, 0, false
		}
	}
	return neg, hours / 24, hours % 24, minutes, seconds, micro, true
}

func binaryInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int16:
		return int64(n), true
	case int8:
		return int64(n), true
	case uint64:
		return int64(n), true // #nosec G115 -- two's-complement reinterpretation
	case uint:
		return int64(n), true // #nosec G115 -- uint size equals uint32 on 32-bit arch or uint64 on 64-bit; both fit in int64.
	case uint32:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint8:
		return int64(n), true
	case bool:
		if n {
			return 1, true
		}
		return 0, true
	case float64:
		return int64(n), true
	case float32:
		return int64(n), true
	default:
		return 0, false
	}
}

func binaryFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case uint64:
		return float64(n), true
	default:
		return 0, false
	}
}

// buildBinaryColumnDefinitions builds column definitions for a binary result
// set with real types, so prepared-statement clients see proper metadata;
// appendBinaryValue writes temporal values in their packed form.
func (c *MySQLClient) buildBinaryColumnDefinitions(columns []string, hints []string) []mysqlColumnDefinition {
	defs := make([]mysqlColumnDefinition, len(columns))
	for i, colName := range columns {
		def := defaultMySQLColumnDefinition(colName)
		if i < len(hints) && hints[i] != "" {
			def.typ, def.charset, def.length, def.decimals, def.flags = mysqlColumnTypeForSQL(hints[i])
		}
		defs[i] = def
	}
	return defs
}

func columnDefTypes(defs []mysqlColumnDefinition) []byte {
	types := make([]byte, len(defs))
	for i := range defs {
		types[i] = defs[i].typ
	}
	return types
}

func (c *MySQLClient) handleStmtClose(data []byte) error {
	if len(data) < 4 {
		return nil
	}
	stmtID := uint32(data[0]) | uint32(data[1])<<8 | uint32(data[2])<<16 | uint32(data[3])<<24
	if stmt, ok := c.getStmtMap()[stmtID]; ok {
		stmt.closeCursor()
		c.longDataTotal -= stmt.clearLongData()
	}
	delete(c.getStmtMap(), stmtID)
	return nil
}

func (c *MySQLClient) handleStmtReset(data []byte) error {
	if len(data) < 4 {
		return c.sendErrorPacket(1210, "malformed COM_STMT_RESET")
	}
	stmtID := uint32(data[0]) | uint32(data[1])<<8 | uint32(data[2])<<16 | uint32(data[3])<<24
	stmt, ok := c.getStmtMap()[stmtID]
	if !ok {
		return c.sendErrorPacket(1243, fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_reset", stmtID))
	}
	c.longDataTotal -= stmt.clearLongData()
	stmt.closeCursor()
	return c.sendOKPacket(0, 0)
}

func (c *MySQLClient) handleStmtFetch(data []byte) error {
	if len(data) < 8 {
		return c.sendErrorPacket(1210, "malformed COM_STMT_FETCH")
	}
	stmtID := binary.LittleEndian.Uint32(data[:4])
	rowCount := binary.LittleEndian.Uint32(data[4:8])
	stmt, ok := c.getStmtMap()[stmtID]
	if !ok {
		return c.sendErrorPacket(1243, fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_fetch", stmtID))
	}
	if stmt.cursor == nil || stmt.cursor.rows == nil {
		return c.sendErrorPacket(1324, "Cursor is not open")
	}
	if rowCount == 0 {
		rowCount = 1
	}
	if rowCount > maxMySQLStmtFetchRows {
		rowCount = maxMySQLStmtFetchRows
	}

	seq := c.sequence + 1
	limit := int(rowCount)
	sent := 0
	exhausted := false
	for sent < limit {
		row, ok, err := stmt.cursor.nextRow()
		if err != nil {
			stmt.closeCursor()
			return c.sendEngineError(err)
		}
		if !ok {
			exhausted = true
			break
		}
		if mysqlRowValueTooLarge(row) {
			// The oversized row was already pulled from the cursor; close it so
			// the cursor/engine.Rows is not leaked and the client does not
			// silently resume past the dropped row on the next FETCH (matching
			// the nextRow error handling above).
			stmt.closeCursor()
			return c.sendErrorPacket(0, "result value too large")
		}
		formatDecimals(row, stmt.cursor.scales)
		formatJSONValues(row, stmt.cursor.jsonCols, stmt.cursor.jsonStringCols)
		stmt.cursor.conv.apply(row)
		if err := c.writePacket(c.buildBinaryRowPacket(row, stmt.cursor.colTypes), seq); err != nil {
			return err
		}
		seq++
		sent++
	}
	if !exhausted && sent == limit {
		row, ok, err := stmt.cursor.nextRow()
		if err != nil {
			stmt.closeCursor()
			return c.sendEngineError(err)
		}
		if ok {
			stmt.cursor.pending = row
		} else {
			exhausted = true
		}
	}

	status := c.statusFlags() | MySQLServerStatusCursorExists
	if exhausted {
		status = c.statusFlags() | MySQLServerStatusLastRowSent
		stmt.closeCursor()
	}
	return c.sendEOFPacketWithStatus(seq, status)
}

func (sc *stmtCursor) nextRow() ([]interface{}, bool, error) {
	if sc == nil || sc.rows == nil {
		return nil, false, nil
	}
	if sc.pending != nil {
		row := sc.pending
		sc.pending = nil
		return row, true, nil
	}
	if !sc.rows.Next() {
		return nil, false, nil
	}
	row := make([]interface{}, len(sc.colTypes))
	dest := make([]interface{}, len(sc.colTypes))
	for i := range dest {
		dest[i] = &row[i]
	}
	if err := sc.rows.Scan(dest...); err != nil {
		return nil, false, err
	}
	return row, true, nil
}

func mysqlRowValueTooLarge(row []interface{}) bool {
	total := 0
	for _, val := range row {
		n := mysqlWireValueLen(val)
		if n > maxMySQLResultValueBytes {
			return true
		}
		total += n + 9 // length prefix
	}
	return total >= maxMySQLPayloadSize
}

func mysqlWireValueLen(v interface{}) int {
	switch val := v.(type) {
	case nil:
		return 0
	case string:
		return len(val)
	case []byte:
		return len(val)
	default:
		return len(valueToWireString(val))
	}
}

// handleStatistics returns a simple statistics string for COM_STATISTICS.
func (c *MySQLClient) handleStatistics() error {
	// s.clients is mutated under s.mu by handleConnection/Close; read the
	// count under the same lock — an unsynchronized len() here races with
	// concurrent connection churn (Go maps are unsafe for concurrent
	// read-during-write).
	c.server.mu.Lock()
	threads := len(c.server.clients)
	c.server.mu.Unlock()

	// MySQL's COM_STATISTICS text (mysqladmin status). Uptime was this
	// connection's age and Questions always 0.
	var vars map[string]int64
	if c.server.db != nil {
		vars = c.server.db.StatusVariables()
	}
	qps := 0.0
	if up := vars["Uptime"]; up > 0 {
		qps = float64(vars["Questions"]) / float64(up)
	}
	stats := fmt.Sprintf("Uptime: %d  Threads: %d  Questions: %d  Slow queries: %d  Opens: %d  Flush tables: 1  Open tables: %d  Queries per second avg: %.3f",
		vars["Uptime"], threads, vars["Questions"], vars["Slow_queries"], vars["Opened_tables"], vars["Open_tables"], qps)
	pkt := []byte(stats)
	seq := c.sequence + 1
	c.sequence = seq
	return c.writePacket(pkt, seq)
}

// handleFieldList handles COM_FIELD_LIST by describing table columns.
// Payload: table_name\0[wildcard]
func (c *MySQLClient) handleFieldList(data []byte) error {
	// Extract null-terminated table name and optional SQL LIKE wildcard filter
	nullIdx := bytes.IndexByte(data, 0)
	var wildcard string
	if nullIdx < 0 {
		nullIdx = len(data)
	} else if nullIdx+1 < len(data) {
		wildcard = strings.TrimRight(string(data[nullIdx+1:]), "\x00")
	}
	tableName := string(data[:nullIdx])
	quotedTableName, err := quoteMySQLIdentifier(tableName)
	if err != nil {
		return c.sendErrorPacket(1046, "invalid table name")
	}

	// COM_FIELD_LIST reveals schema metadata; require read privileges.
	if err := c.authorizeStatement("DESCRIBE " + quotedTableName); err != nil {
		return c.sendErrorPacket(mysqlErrAccessDenied, sanitizeMySQLError(err))
	}

	ctx, cancel := c.queryContext()
	defer cancel()

	// Use DESCRIBE to get column info
	rows, err := c.engineDB().Query(ctx, "DESCRIBE "+quotedTableName)
	if err != nil {
		return c.sendEngineError(err)
	}
	defer rows.Close()

	seq := c.sequence + 1
	for rows.Next() {
		row := make([]interface{}, 6)
		dest := make([]interface{}, len(row))
		for i := range dest {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return c.sendEngineError(err)
		}
		if wildcard != "" {
			colName, _ := row[0].(string)
			if !matchFieldListWildcard(colName, wildcard) {
				continue
			}
		}
		colPkt := c.buildColumnDefPacketWithDefinition(mysqlColumnDefinitionFromDescribe(tableName, row))
		if err := c.writePacket(colPkt, seq); err != nil {
			return err
		}
		seq++
	}

	return c.sendEOFPacket(seq)
}

func matchFieldListWildcard(name, pattern string) bool {
	if pattern == "" || pattern == "%" {
		return true
	}
	n := []rune(strings.ToLower(name))
	p := []rune(strings.ToLower(pattern))
	ni, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for ni < len(n) {
		if pi < len(p) && (p[pi] == '_' || p[pi] == n[ni]) {
			ni++
			pi++
		} else if pi < len(p) && p[pi] == '%' {
			starIdx = pi
			matchIdx = ni
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			ni = matchIdx
		} else {
			return false
		}
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

// handleResetConnection handles COM_RESET_CONNECTION by clearing session state.
// That includes rolling back an open transaction: connection pools reset a
// connection before handing it to the next user, who otherwise inherited the
// previous user's uncommitted transaction and could commit its writes.
// Transaction state lives on the connection's goroutine, where this runs.
func (c *MySQLClient) handleResetConnection() error {
	if c.server != nil {
		for _, db := range c.connectionDBs() {
			db.AbortConnTransaction()
			db.ReleaseSessionLocks(c.session)
		}
	}
	for _, stmt := range c.stmts {
		stmt.closeCursor()
		stmt.clearLongData()
	}
	c.longDataTotal = 0
	// MySQL 8.x COM_RESET_CONNECTION preserves the currently selected schema.
	prevDB := c.database
	c.resetSession()
	if prevDB != "" {
		c.useDatabase(prevDB)
	}
	c.setSessionUser()
	c.stmts = make(map[uint32]*preparedStmt)
	c.nextStmtID = 0
	c.clearSessionTrack()
	c.trackStateChanged()
	return c.sendOKPacket(0, 0)
}

// resetSession gives the connection a fresh session (settings, user
// variables, LAST_INSERT_ID), as on connect and COM_RESET_CONNECTION.
func (c *MySQLClient) resetSession() {
	c.prepCache = nil
	sess := engine.NewSession()
	c.session = sess
	c.sessionAtom.Store(sess)
	c.session.SetReportChangedRows(c.capabilities&mysqlClientFoundRows == 0)
	if c.handshakeCharset != "" {
		c.session.SetConnectionCharset(c.handshakeCharset) // COM_RESET_CONNECTION keeps it
		c.session.SetConnectionCollation(c.handshakeCollation)
	}
	if c.server != nil {
		c.session.SetSystemVariable("version", c.server.version)
	}
	c.session.SetSystemVariable("connection_id", int64(c.connID))
	c.session.SetSystemVariable("max_allowed_packet", int64(c.server.maxPacket()))
	waitSecs := int64(c.server.idleTimeout() / time.Second)
	c.session.SetSystemVariable("wait_timeout", waitSecs)
	c.session.SetSystemVariable("interactive_timeout", waitSecs)
	if addr := c.server.listenerAddr(); addr != nil {
		if _, port, err := net.SplitHostPort(addr.String()); err == nil {
			if n, err := strconv.ParseInt(port, 10, 64); err == nil {
				c.session.SetSystemVariable("port", n)
			}
		}
	}
	if c.server != nil {
		if tlsConf, _ := c.server.tlsSnapshot(); tlsConf != nil {
			c.session.SetSystemVariable("have_ssl", "YES")
		}
	}
	// MySQL reads "text" as a string unless sql_mode has ANSI_QUOTES.
	c.session.SetDoubleQuotedStrings(true)
	// MySQL assigns a single-table UPDATE's SET items left to right.
	c.session.SetSequentialUpdateSet(true)
	c.session.SetMySQLExplain(true)
	// MySQL refuses loosely grouped queries under ONLY_FULL_GROUP_BY.
	c.session.SetOnlyFullGroupByChecks(true)
	c.session.SetTableFilter(c.tableVisible)
	c.session.SetProcessList(c.processRows)
	c.session.SetConnectAttrs(
		func() [][]interface{} { return c.connectAttrRows(false) },
		func() [][]interface{} { return c.connectAttrRows(true) },
	)
	if c.baseCtx == nil {
		c.baseCtx = c.ctx
		if c.baseCtx == nil {
			c.baseCtx = context.Background()
		}
	}
	c.ctx = engine.WithSession(c.baseCtx, c.session)
}

// tableVisible reports whether information_schema and SHOW list table to
// the connected user: with authentication on, only tables the user holds
// some privilege on, as in MySQL.
func (c *MySQLClient) tableVisible(table string) bool {
	authenticator, enabled := c.server.authSnapshot()
	if !enabled {
		return true
	}
	return authenticator.HasAnyPrivilegeOnTableInDatabase(c.username, c.database, table)
}

// useDatabase records the database the client selected (handshake or
// COM_INIT_DB); DATABASE() and information_schema report it.
func (c *MySQLClient) useDatabase(name string) {
	c.database = name
	if name != "" && c.engineDB() != nil {
		c.engineDB().NoteDatabaseName(name)
	}
	if c.session != nil && name != "" {
		c.session.SetSystemVariable("database", name)
		c.trackSchemaChange(name)
	}
}

// mysqlSaltBytes makes a random scramble usable by every client: bytes
// 1..127 without '$', as MySQL generates them. MySQL Connector/J reads the
// scramble as an ASCII string, so bytes above 127 became '?' and every
// login failed; a 0 byte ends the NUL-terminated second part early.
func mysqlSaltBytes(b []byte) {
	for i := range b {
		b[i] &= 0x7f
		if b[i] == 0 || b[i] == '$' {
			b[i]++
		}
	}
}

// affectedRows is the count an OK packet reports for result: matched rows
// with CLIENT_FOUND_ROWS, changed rows without it (MySQL's rule).
func (c *MySQLClient) affectedRows(result engine.Result) int64 {
	if c.capabilities&mysqlClientFoundRows != 0 {
		return result.RowsAffected
	}
	return result.ChangedRows()
}

// mysqlServerStatusNoBackslashEscapes is SERVER_STATUS_NO_BACKSLASH_ESCAPES.
const mysqlServerStatusNoBackslashEscapes = 0x0200

// intWidth is an integer type's display length: its declared display
// width (INT(5) is 5, as MySQL sends it), else the type's own.
func intWidth(sqlType string, signedLength uint32, unsigned uint16) uint32 {
	if n, ok := typeLengthArg(sqlType); ok && n > 0 {
		return n
	}
	return intDisplayLength(signedLength, unsigned)
}
