package protocol

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// MySQL 8.x handshake capability flags and OK-packet status / session-track
// constants for CLIENT_CONNECT_ATTRS and CLIENT_SESSION_TRACK.
const (
	mysqlClientConnectAttrs        = 0x00100000
	mysqlClientSessionTrack        = 0x00800000
	mysqlServerSessionStateChanged = 0x4000

	mysqlSessionTrackSystemVariables byte = 0x00
	mysqlSessionTrackSchema          byte = 0x01
	mysqlSessionTrackStateChange     byte = 0x02

	maxMySQLConnectAttrBytes = 64 * 1024
	maxMySQLConnectAttrs     = 128
)

// connectAttr is one key/value connection attribute sent by a client that
// negotiated CLIENT_CONNECT_ATTRS (exposed via performance_schema.session_connect_attrs).
type connectAttr struct {
	Name  string
	Value string
}

// trackedSessionState buffers session-state changes accumulated during a single
// command so sendOKPacketInfo can emit them when CLIENT_SESSION_TRACK is active.
type trackedSessionState struct {
	schemaSet   bool
	schema      string
	sysVars     [][2]string
	stateChange bool
}

// trackedSystemVarNames mirrors MySQL's default session_track_system_variables
// plus sql_mode (which drivers and pools inspect when reusing connections).
var trackedSystemVarNames = []string{
	"autocommit",
	"character_set_client",
	"character_set_connection",
	"character_set_results",
	"sql_mode",
	"time_zone",
}

// parseConnectAttrs decodes the length-encoded connection attributes block sent
// at the tail of HandshakeResponse41 and COM_CHANGE_USER when CLIENT_CONNECT_ATTRS
// is negotiated.
func parseConnectAttrs(b []byte) ([]connectAttr, error) {
	if len(b) == 0 {
		return nil, nil
	}
	totalLen, n := readLenEncInt(b)
	if n == 0 {
		return nil, fmt.Errorf("malformed connect attributes length")
	}
	if totalLen > maxMySQLConnectAttrBytes {
		return nil, fmt.Errorf("connect attributes block too large: %d bytes", totalLen)
	}
	rest := b[n:]
	if uint64(len(rest)) < totalLen {
		return nil, fmt.Errorf("connect attributes block truncated: need %d bytes, have %d", totalLen, len(rest))
	}
	block := rest[:totalLen]
	var attrs []connectAttr
	off := 0
	for off < len(block) {
		if len(attrs) >= maxMySQLConnectAttrs {
			return nil, fmt.Errorf("too many connect attributes (max %d)", maxMySQLConnectAttrs)
		}
		kLen, kn := readLenEncInt(block[off:])
		if kn == 0 || uint64(len(block)-off-kn) < kLen {
			return nil, fmt.Errorf("malformed connect attribute key")
		}
		off += kn
		key := string(block[off : off+int(kLen)])
		off += int(kLen)

		vLen, vn := readLenEncInt(block[off:])
		if vn == 0 || uint64(len(block)-off-vn) < vLen {
			return nil, fmt.Errorf("malformed connect attribute value")
		}
		off += vn
		val := string(block[off : off+int(vLen)])
		off += int(vLen)

		attrs = append(attrs, connectAttr{Name: key, Value: val})
	}
	return attrs, nil
}

func (c *MySQLClient) setConnectAttrs(attrs []connectAttr) {
	if len(attrs) == 0 {
		c.connectAttrsAtom.Store(nil)
		return
	}
	copied := append([]connectAttr(nil), attrs...)
	c.connectAttrsAtom.Store(&copied)
}

func (c *MySQLClient) connectAttrsSnapshot() []connectAttr {
	p := c.connectAttrsAtom.Load()
	if p == nil {
		return nil
	}
	return *p
}

// connectAttrRows builds rows for performance_schema.session_connect_attrs
// (accountOnly == false) or performance_schema.session_account_connect_attrs
// (accountOnly == true) with MySQL 8.4 columns:
// (PROCESSLIST_ID, ATTR_NAME, ATTR_VALUE, ORDINAL_POSITION).
func (c *MySQLClient) connectAttrRows(accountOnly bool) [][]interface{} {
	if c.server == nil {
		return nil
	}
	c.server.mu.Lock()
	targets := make([]*MySQLClient, 0, len(c.server.sessions))
	for _, t := range c.server.sessions {
		targets = append(targets, t)
	}
	c.server.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool { return targets[i].connID < targets[j].connID })

	var rows [][]interface{}
	for _, t := range targets {
		if accountOnly {
			if t.username != c.username {
				continue
			}
		} else if !c.seesConnection(t) {
			continue
		}
		attrs := t.connectAttrsSnapshot()
		for ord, a := range attrs {
			rows = append(rows, []interface{}{
				int64(t.connID),
				a.Name,
				a.Value,
				int64(ord),
			})
		}
	}
	return rows
}

func (c *MySQLClient) tracksSessionState() bool {
	return c.capabilities&mysqlClientSessionTrack != 0
}

func (c *MySQLClient) clearSessionTrack() {
	c.sessionTrack = trackedSessionState{}
}

func (c *MySQLClient) trackSchemaChange(schema string) {
	if !c.tracksSessionState() {
		return
	}
	c.sessionTrack.schemaSet = true
	c.sessionTrack.schema = schema
}

func (c *MySQLClient) trackSysVarChange(name, value string) {
	if !c.tracksSessionState() {
		return
	}
	for i := range c.sessionTrack.sysVars {
		if strings.EqualFold(c.sessionTrack.sysVars[i][0], name) {
			c.sessionTrack.sysVars[i][1] = value
			return
		}
	}
	c.sessionTrack.sysVars = append(c.sessionTrack.sysVars, [2]string{name, value})
}

func (c *MySQLClient) trackStateChanged() {
	if !c.tracksSessionState() {
		return
	}
	c.sessionTrack.stateChange = true
}

// snapshotTrackedVars captures the current values of tracked system variables
// and the active schema name prior to executing a statement that may mutate them.
func (c *MySQLClient) snapshotTrackedVars() (schema string, vars map[string]string) {
	if !c.tracksSessionState() || c.session == nil {
		return "", nil
	}
	schema = c.session.Database()
	vars = make(map[string]string, len(trackedSystemVarNames))
	for _, name := range trackedSystemVarNames {
		vars[name] = c.trackedSysVarValue(name)
	}
	return schema, vars
}

func (c *MySQLClient) diffTrackedVars(prevSchema string, prevVars map[string]string) {
	if !c.tracksSessionState() || c.session == nil || prevVars == nil {
		return
	}
	if curSchema := c.session.Database(); curSchema != prevSchema && curSchema != "" {
		c.trackSchemaChange(curSchema)
	}
	for _, name := range trackedSystemVarNames {
		cur := c.trackedSysVarValue(name)
		if cur != prevVars[name] {
			c.trackSysVarChange(name, cur)
		}
	}
}

func (c *MySQLClient) trackedSysVarValue(name string) string {
	if c.session == nil {
		return ""
	}
	switch name {
	case "autocommit":
		if c.session.Autocommit() {
			return "ON"
		}
		return "OFF"
	default:
		if v, ok := c.session.SystemVariable(name); ok && v != nil {
			switch x := v.(type) {
			case string:
				return x
			case bool:
				if x {
					return "ON"
				}
				return "OFF"
			case int64:
				return strconv.FormatInt(x, 10)
			default:
				return fmt.Sprintf("%v", x)
			}
		}
		return ""
	}
}

// consumeSessionTrackPayload encodes and clears any pending session-state
// tracking changes in MySQL 8.x OK-packet wire format.
func (c *MySQLClient) consumeSessionTrackPayload() []byte {
	st := c.sessionTrack
	c.sessionTrack = trackedSessionState{}
	if !c.tracksSessionState() {
		return nil
	}
	if !st.schemaSet && len(st.sysVars) == 0 && !st.stateChange {
		return nil
	}
	var out []byte
	for _, kv := range st.sysVars {
		var entry []byte
		entry = appendLenEncString(entry, kv[0])
		entry = appendLenEncString(entry, kv[1])
		out = append(out, mysqlSessionTrackSystemVariables)
		out = appendLenEncBytes(out, entry)
	}
	if st.schemaSet {
		var entry []byte
		entry = appendLenEncString(entry, st.schema)
		out = append(out, mysqlSessionTrackSchema)
		out = appendLenEncBytes(out, entry)
	}
	if st.stateChange {
		var entry []byte
		entry = appendLenEncString(entry, "1")
		out = append(out, mysqlSessionTrackStateChange)
		out = appendLenEncBytes(out, entry)
	}
	return out
}

func appendLenEncBytes(dst, b []byte) []byte {
	dst = appendLenEncInt(dst, uint64(len(b)))
	return append(dst, b...)
}
