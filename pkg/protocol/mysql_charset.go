package protocol

import (
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/charset"
)

// Connection character sets. MySQL converts statement text (and string
// parameters) from character_set_client to the stored character set, and
// result text, column names and error messages to character_set_results.
// A client that connects with latin1 (the handshake collation, SET NAMES
// latin1: the mysql CLI in a container without a locale does) sends 'ç'
// as the byte E7, and a Japanese application with SET NAMES sjis sends
// '表' as 95 5C, whose second byte is a backslash; stored as is, the row
// held invalid UTF-8 and the lexer read the backslash as an escape, and
// text written by other clients came back as UTF-8 bytes. CobaltDB stores
// UTF-8, so the session's codecs (pkg/charset, MySQL 8.4's tables)
// convert both ways here; utf8mb4/utf8mb3 text needs no conversion and
// binary is passed through.

// charsetForCollationID names the character set of a handshake
// collation: the session's character_set_client and _results. A
// collation MySQL does not know, or one of a set that cannot be a client
// character set (ucs2, utf16, utf32), leaves the server's utf8mb4.
func charsetForCollationID(id byte) string {
	if c, ok := charset.CollationByID(id); ok && charset.ClientAllowed(c.Charset) {
		return c.Charset
	}
	return "utf8mb4"
}

// collationNameForID names the collation a client announced in the
// handshake ("" for others): MySQL makes it the session's
// collation_connection, which string literals compare under (go-sql-driver
// sends 45, utf8mb4_general_ci; MySQL 8 clients 255).
func collationNameForID(id byte) string {
	if c, ok := charset.CollationByID(id); ok && charset.ClientAllowed(c.Charset) {
		return c.Name
	}
	return ""
}

// clientCodec converts statement text from character_set_client (nil:
// UTF-8 already).
func (c *MySQLClient) clientCodec() *charset.Codec {
	if c.session == nil {
		return nil
	}
	return c.session.ClientCodec()
}

// resultsCodec converts result text to character_set_results (nil: sent
// as stored).
func (c *MySQLClient) resultsCodec() *charset.Codec {
	if c.session == nil {
		return nil
	}
	return c.session.ResultsCodec()
}

// clientText converts statement text from character_set_client.
func (c *MySQLClient) clientText(s string) string {
	if cc := c.clientCodec(); cc != nil {
		return cc.Decode(s)
	}
	return s
}

// resultText converts a name or message to character_set_results.
func (c *MySQLClient) resultText(s string) string {
	if rc := c.resultsCodec(); rc != nil {
		return rc.Encode(s)
	}
	return s
}

// resultConversion converts a result's text columns to
// character_set_results.
type resultConversion struct {
	codec *charset.Codec
	cols  []bool // the converted columns
}

// resultConversionFor marks the result columns whose values are converted:
// text columns (charset utf8mb4) when results have another character set,
// else nil. Their definitions are rewritten to that set (its default
// collation's id, and byte lengths of its longest character).
func (c *MySQLClient) resultConversionFor(defs []mysqlColumnDefinition) *resultConversion {
	// Text columns name character_set_results' collation as it was set,
	// as MySQL's metadata does (255 after a utf8mb4_0900_ai_ci
	// handshake or SET NAMES utf8mb4, 46 after SET NAMES utf8mb4 COLLATE
	// utf8mb4_bin).
	var resultsID uint16
	if c.session != nil {
		resultsID = c.session.ResultsCollationID()
	}
	rc := c.resultsCodec()
	if rc == nil {
		if resultsID != 0 {
			for i := range defs {
				if defs[i].charset == mysqlCharsetUTF8GeneralCI {
					defs[i].charset = resultsID
				}
			}
		}
		return nil
	}
	if resultsID == 0 {
		resultsID = rc.CollationID()
	}
	conv := &resultConversion{codec: rc, cols: make([]bool, len(defs))}
	for i := range defs {
		if defs[i].charset == mysqlCharsetUTF8GeneralCI {
			conv.cols[i] = true
			defs[i].charset = resultsID
			if defs[i].typ == MySQLTypeBlob {
				// A text BLOB's length is its byte limit times the longest
				// character (mysqlColumnTypeForSQL); a capped one stays capped.
				if defs[i].length != 4294967295 {
					defs[i].length = blobResultLength(uint64(defs[i].length/4), rc.MaxLen())
				}
				continue
			}
			if defs[i].length != 4294967295 { // a capped length stays capped (a LONG_BLOB's)
				defs[i].length = defs[i].length / 4 * uint32(rc.MaxLen()) // utf8mb4 lengths count 4 bytes a character
			}
		}
	}
	return conv
}

// apply converts the marked columns' text values of a result row.
func (conv *resultConversion) apply(row []interface{}) {
	if conv == nil {
		return
	}
	for i := range row {
		if i >= len(conv.cols) || !conv.cols[i] {
			continue
		}
		switch v := row[i].(type) {
		case string:
			row[i] = conv.codec.Encode(v)
		case catalog.StringBox:
			row[i] = conv.codec.Encode(v.String())
		case []byte:
			row[i] = []byte(conv.codec.Encode(string(v)))
		}
	}
}

// clientParams converts string parameters of a COM_STMT_EXECUTE from
// character_set_client; BLOB-typed parameters are binary and kept.
func (c *MySQLClient) clientParams(args []interface{}, types []byte) {
	cc := c.clientCodec()
	if cc == nil {
		return
	}
	for i, a := range args {
		str, ok := a.(string)
		if !ok || i >= len(types) {
			continue
		}
		switch types[i] {
		case MySQLTypeVarchar, MySQLTypeVarString, MySQLTypeString:
			args[i] = cc.Decode(str)
		}
	}
}

// blobResultLength is a text BLOB result's column length: its byte
// limit times the result character set's longest character, capped at
// 2^32-1, as MySQL sends it (TEXT in latin1 results 65,535, in utf8mb4
// 262,140).
func blobResultLength(bytes uint64, maxLen int) uint32 {
	if n := bytes * uint64(maxLen); n < 4294967295 {
		return uint32(n)
	}
	return 4294967295
}
