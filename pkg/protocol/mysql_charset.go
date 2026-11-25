package protocol

import (
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// latin1 connections. MySQL converts statement text (and string
// parameters) from character_set_client to the stored character set, and
// result text, column names and error messages to character_set_results.
// A client that connects with latin1 (the handshake collation, SET NAMES
// latin1: the mysql CLI in a container without a locale does) sends
// 'ç' as the byte E7; stored as is, the row held invalid UTF-8 and other
// clients read garbage, and text written by them came back as UTF-8 bytes
// the latin1 client displayed as two characters. CobaltDB stores UTF-8, so
// latin1 is converted both ways here; other character sets are UTF-8
// already (utf8mb4, utf8mb3, ascii) or passed through (binary).
//
// MySQL's latin1 is Windows-1252 with the five bytes it leaves undefined
// (0x81, 0x8D, 0x8F, 0x90, 0x9D) mapped to the C1 controls of the same
// number, so every byte has a character and the conversion round-trips.

// mysqlCollationLatin1 is latin1_swedish_ci, the latin1 result charset.
const mysqlCollationLatin1 uint16 = 8

// cp1252High maps the bytes 0x80..0x9F to their characters.
var cp1252High = [32]rune{
	0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021,
	0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
	0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
	0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
}

// cp1252Byte is the reverse of cp1252High.
var cp1252Byte = func() map[rune]byte {
	m := make(map[rune]byte, len(cp1252High))
	for i, r := range cp1252High {
		m[r] = byte(0x80 + i)
	}
	return m
}()

// latin1ToUTF8 decodes latin1 bytes.
func latin1ToUTF8(s string) string {
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			ascii = false
			break
		}
	}
	if ascii {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + len(s)/2)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c < 0x80:
			b.WriteByte(c)
		case c < 0xA0:
			b.WriteRune(cp1252High[c-0x80])
		default:
			b.WriteRune(rune(c))
		}
	}
	return b.String()
}

// utf8ToLatin1 encodes text as latin1; a character latin1 lacks becomes
// '?', as MySQL converts it. Bytes that are not UTF-8 pass through.
func utf8ToLatin1(s string) string {
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			ascii = false
			break
		}
	}
	if ascii {
		return s
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size <= 1:
			b = append(b, s[i])
		case r < 0x80:
			b = append(b, byte(r))
		case r >= 0xA0 && r <= 0xFF:
			b = append(b, byte(r))
		default:
			if c, ok := cp1252Byte[r]; ok {
				b = append(b, c)
			} else {
				b = append(b, '?')
			}
		}
		i += size
	}
	return string(b)
}

// charsetForCollationID names the character set of a handshake collation.
// collationNameForID names the collations clients announce in the
// handshake ("" for others): MySQL makes it the session's
// collation_connection, which string literals compare under (go-sql-driver
// sends 45, utf8mb4_general_ci; MySQL 8 clients 255).
func collationNameForID(id byte) string {
	switch id {
	case 5:
		return "latin1_german1_ci"
	case 8:
		return "latin1_swedish_ci"
	case 11:
		return "ascii_general_ci"
	case 31:
		return "latin1_german2_ci"
	case 33:
		return "utf8mb3_general_ci"
	case 45:
		return "utf8mb4_general_ci"
	case 46:
		return "utf8mb4_bin"
	case 47:
		return "latin1_bin"
	case 48:
		return "latin1_general_ci"
	case 63:
		return "binary"
	case 65:
		return "ascii_bin"
	case 83:
		return "utf8mb3_bin"
	case 192:
		return "utf8mb3_unicode_ci"
	case 224:
		return "utf8mb4_unicode_ci"
	case 246:
		return "utf8mb4_unicode_520_ci"
	case 255:
		return "utf8mb4_0900_ai_ci"
	}
	return ""
}

func charsetForCollationID(id byte) string {
	switch id {
	case 5, 8, 15, 31, 47, 48, 49, 94:
		return "latin1"
	case 33, 83:
		return "utf8mb3"
	case 63:
		return "binary"
	case 11, 65:
		return "ascii"
	}
	if id >= 192 && id <= 215 || id == 223 {
		return "utf8mb3"
	}
	return "utf8mb4"
}

// clientLatin1 reports whether statement text arrives as latin1.
func (c *MySQLClient) clientLatin1() bool {
	return c.session != nil && c.session.ClientLatin1()
}

// resultsLatin1 reports whether result text is sent as latin1.
func (c *MySQLClient) resultsLatin1() bool {
	return c.session != nil && c.session.ResultsLatin1()
}

// clientText converts statement text from character_set_client.
func (c *MySQLClient) clientText(s string) string {
	if c.clientLatin1() {
		return latin1ToUTF8(s)
	}
	return s
}

// resultText converts a name or message to character_set_results.
func (c *MySQLClient) resultText(s string) string {
	if c.resultsLatin1() {
		return utf8ToLatin1(s)
	}
	return s
}

// latin1Columns marks the result columns whose values are converted:
// text columns (charset utf8mb4) when results are latin1, else nil. Their
// definitions are rewritten to latin1 (charset and byte length).
func (c *MySQLClient) latin1Columns(defs []mysqlColumnDefinition) []bool {
	if !c.resultsLatin1() {
		return nil
	}
	cols := make([]bool, len(defs))
	for i := range defs {
		if defs[i].charset == mysqlCharsetUTF8GeneralCI {
			cols[i] = true
			defs[i].charset = mysqlCollationLatin1
			defs[i].length /= 4 // utf8mb4 lengths count 4 bytes a character
		}
	}
	return cols
}

// latin1Row converts the marked columns' text values of a result row.
func latin1Row(row []interface{}, cols []bool) {
	for i := range row {
		if i >= len(cols) || !cols[i] {
			continue
		}
		switch v := row[i].(type) {
		case string:
			row[i] = utf8ToLatin1(v)
		case catalog.StringBox:
			row[i] = utf8ToLatin1(v.String())
		case []byte:
			row[i] = []byte(utf8ToLatin1(string(v)))
		}
	}
}

// clientParams converts string parameters of a COM_STMT_EXECUTE from
// character_set_client; BLOB-typed parameters are binary and kept.
func (c *MySQLClient) clientParams(args []interface{}, types []byte) {
	if !c.clientLatin1() {
		return
	}
	for i, a := range args {
		str, ok := a.(string)
		if !ok || i >= len(types) {
			continue
		}
		switch types[i] {
		case MySQLTypeVarchar, MySQLTypeVarString, MySQLTypeString:
			args[i] = latin1ToUTF8(str)
		}
	}
}
