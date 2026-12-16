package protocol

import (
	"bytes"
	"fmt"
	"io"
	"net"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/logger"
)

// mysqlClientSecureConnection marks a length-prefixed auth response.
const mysqlClientSecureConnection = 0x00008000

// handleChangeUser answers COM_CHANGE_USER: the connection logs in again
// as another user (or the same one) and starts a fresh session, as
// mysql2's changeUser, PHP's mysqli::change_user and connection pools
// that reuse connections across users do. It was an unsupported command.
// A failed login closes the connection, as in MySQL.
func (c *MySQLClient) handleChangeUser(data []byte) error {
	user, rest, ok := cutNul(data)
	if !ok || len(user) > maxMySQLUsernameBytes {
		return c.sendErrorPacket(1047, "Malformed COM_CHANGE_USER")
	}
	var authResponse []byte
	if c.capabilities&mysqlClientSecureConnection != 0 {
		if len(rest) < 1 || int(rest[0]) > len(rest)-1 || int(rest[0]) > maxMySQLAuthResponseBytes {
			return c.sendErrorPacket(1047, "Malformed COM_CHANGE_USER")
		}
		authResponse, rest = rest[1:1+int(rest[0])], rest[1+int(rest[0]):]
	} else if authResponse, rest, ok = cutNul(rest); !ok {
		return c.sendErrorPacket(1047, "Malformed COM_CHANGE_USER")
	}
	database, rest, _ := cutNul(rest)
	if len(database) > maxMySQLDatabaseBytes {
		return c.sendErrorPacket(1047, "Malformed COM_CHANGE_USER")
	}
	plugin := ""
	var charsetID byte
	var newAttrs []connectAttr
	hasNewAttrs := false
	if len(rest) >= 2 { // character set (2-byte little-endian collation ID)
		charsetID = rest[0]
		rest = rest[2:]
		if c.capabilities&mysqlClientPluginAuth != 0 {
			if name, after, ok := cutNul(rest); ok && len(name) <= 64 {
				plugin = string(name)
				rest = after
			}
		}
		if c.capabilities&mysqlClientConnectAttrs != 0 && len(rest) > 0 {
			parsed, err := parseConnectAttrs(rest)
			if err != nil {
				return c.sendErrorPacket(1047, "Malformed COM_CHANGE_USER connect attributes")
			}
			newAttrs = parsed
			hasNewAttrs = true
		}
	}

	// The previous user's transaction, locks and statements end here.
	for _, db := range c.connectionDBs() {
		db.AbortConnTransaction()
		db.ReleaseSessionLocks(c.session)
	}
	for _, stmt := range c.stmts {
		stmt.closeCursor()
		stmt.clearLongData()
	}
	c.stmts = make(map[uint32]*preparedStmt)
	c.nextStmtID = 0
	c.longDataTotal = 0

	c.username = string(user)
	c.authResponse = append([]byte(nil), authResponse...)
	c.clientPlugin = plugin
	if authenticator, enabled := c.server.authSnapshot(); enabled {
		if err := c.authenticate(authenticator, auth.SourceFromAddr(c.conn.RemoteAddr())); err != nil {
			if sendErr := c.sendErrorPacket(1045, fmt.Sprintf("Access denied for user '%s'", c.username)); sendErr != nil {
				logger.GetGlobalLogger().Errorf("failed to send auth error to client: %v", sendErr)
			}
			return io.EOF
		}
	}
	if charsetID != 0 {
		c.handshakeCharset = charsetForCollationID(charsetID)
		c.handshakeCollation = collationNameForID(charsetID)
	}
	c.database = ""
	c.clearSessionTrack()
	c.resetSession()
	if c.capabilities&mysqlClientConnectAttrs != 0 {
		if hasNewAttrs {
			c.setConnectAttrs(newAttrs)
		} else {
			c.setConnectAttrs(nil)
		}
	}
	if err := c.selectDatabase(string(database)); err != nil {
		return c.sendEngineError(err)
	}
	c.setSessionUser()
	c.activity.register(c.username, c.conn.RemoteAddr().String())
	c.trackStateChanged()
	return c.sendOKPacket(0, 0)
}

// cutNul splits b at its first NUL byte.
func cutNul(b []byte) (before, after []byte, ok bool) {
	i := bytes.IndexByte(b, 0)
	if i < 0 {
		return b, nil, false
	}
	return b[:i], b[i+1:], true
}

// setSessionUser gives the session its USER() (user@client host) and
// CURRENT_USER() (the account, user@%); both were the constant
// root@localhost.
func (c *MySQLClient) setSessionUser() {
	user := c.username
	if user == "" {
		user = "root"
	}
	host := "localhost"
	if c.conn != nil && c.conn.RemoteAddr() != nil {
		if h, _, err := net.SplitHostPort(c.conn.RemoteAddr().String()); err == nil {
			host = h
		}
	}
	c.session.SetSystemVariable("session_user", user+"@"+host)
	c.session.SetSystemVariable("current_user", user+"@%")
}
