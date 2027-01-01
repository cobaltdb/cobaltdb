package query

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Statement digests follow MySQL 8.4's (sql/sql_digest.cc): the lexer's
// tokens are stored two bytes each (identifiers with their text), values
// fold into ? and lists of them, and the digest is the SHA-256 of that
// storage, so DIGEST values match MySQL's for statements lexed alike. The
// tokens are MySQL's own numbers (statement_digest_tokens.go).

// MaxDigestLength is the token storage a digest keeps (MySQL's
// max_digest_length default); a longer statement's digest stops there.
const MaxDigestLength = 1024

// Digest special tokens (gen_lex_token.cc's range_for_digests).
const (
	dtokGenericValue          uint16 = 1100
	dtokGenericValueList      uint16 = 1101
	dtokRowSingleValue        uint16 = 1102
	dtokRowSingleValueList    uint16 = 1103
	dtokRowMultipleValue      uint16 = 1104
	dtokRowMultipleValueList  uint16 = 1105
	dtokTokIdent              uint16 = 1106
	dtokHintCommentOpen       uint16 = 1108
	dtokHintCommentClose      uint16 = 1109
	dtokInGenericValueExpress uint16 = 1110
)

var digestSpecialText = map[uint16]string{
	dtokGenericValue:          "?",
	dtokGenericValueList:      "?, ...",
	dtokRowSingleValue:        "(?)",
	dtokRowSingleValueList:    "(?) /* , ... */",
	dtokRowMultipleValue:      "(...)",
	dtokRowMultipleValueList:  "(...) /* , ... */",
	dtokHintCommentOpen:       "/*+",
	dtokHintCommentClose:      "*/",
	dtokInGenericValueExpress: "IN (...)",
}

// StatementDigest returns a statement's digest (64 hexadecimal digits)
// and digest text, as MySQL's STATEMENT_DIGEST and STATEMENT_DIGEST_TEXT
// and performance_schema compute them. ansiQuotes reads "x" as an
// identifier, noBackslash leaves backslashes alone in strings.
func StatementDigest(sql string, ansiQuotes, noBackslash bool) (string, string) {
	d := &digester{max: MaxDigestLength}
	lx := digestLexer{src: sql, d: d, ansiQuotes: ansiQuotes, noBackslash: noBackslash}
	lx.run()
	sum := sha256.Sum256(d.buf)
	return hex.EncodeToString(sum[:]), d.text()
}

// digester is MySQL's sql_digest_storage with its reductions.
type digester struct {
	buf    []byte
	lastID int // the storage length after the last identifier: reductions never look past it
	full   bool
	max    int
}

func (d *digester) store(tok uint16) {
	if len(d.buf)+2 > d.max {
		d.full = true
		return
	}
	d.buf = append(d.buf, byte(tok), byte(tok>>8))
}

func (d *digester) storeIdent(tok uint16, name string) {
	if len(d.buf)+4+len(name) > d.max {
		d.full = true
		return
	}
	d.buf = append(d.buf, byte(tok), byte(tok>>8), byte(len(name)), byte(len(name)>>8))
	d.buf = append(d.buf, name...)
}

func (d *digester) tokenAt(i int) uint16 { return uint16(d.buf[i]) | uint16(d.buf[i+1])<<8 }

// last returns the n tokens before the end (0 when an identifier or the
// start comes first), nearest first.
func (d *digester) last(n int) [3]uint16 {
	var t [3]uint16
	at := len(d.buf)
	for i := 0; i < n && at-2 >= d.lastID; i++ {
		at -= 2
		t[i] = d.tokenAt(at)
	}
	return t
}

func (d *digester) drop(tokens int) { d.buf = d.buf[:len(d.buf)-2*tokens] }

// value adds a literal (digest_add_token's value branch); number tells a
// number, whose sign folds into it after a token an expression follows.
func (d *digester) value(number bool) {
	if d.full {
		return
	}
	if number {
		for {
			t := d.last(2)
			if (t[0] == '-' || t[0] == '+') && digestStartsExpr[t[1]] {
				d.drop(1)
				continue
			}
			break
		}
	}
	tok := dtokGenericValue
	t := d.last(2)
	if (t[1] == dtokGenericValue || t[1] == dtokGenericValueList) && t[0] == ',' {
		d.drop(2)
		tok = dtokGenericValueList
	}
	d.store(tok)
}

// closeParen adds ')' with its row reductions.
func (d *digester) closeParen() {
	if d.full {
		return
	}
	tok := uint16(')')
	t := d.last(2)
	switch {
	case t[0] == dtokGenericValue && t[1] == '(':
		d.drop(2)
		tok = dtokRowSingleValue
		t = d.last(2)
		if (t[1] == dtokRowSingleValue || t[1] == dtokRowSingleValueList) && t[0] == ',' {
			d.drop(2)
			tok = dtokRowSingleValueList
		} else if t[0] == dtokInSym {
			d.drop(1)
			tok = dtokInGenericValueExpress
		}
	case t[0] == dtokGenericValueList && t[1] == '(':
		d.drop(2)
		tok = dtokRowMultipleValue
		t = d.last(2)
		if (t[1] == dtokRowMultipleValue || t[1] == dtokRowMultipleValueList) && t[0] == ',' {
			d.drop(2)
			tok = dtokRowMultipleValueList
		} else if t[0] == dtokInSym {
			d.drop(1)
			tok = dtokInGenericValueExpress
		}
	}
	d.store(tok)
}

func (d *digester) token(tok uint16) {
	if !d.full {
		d.store(tok)
	}
}

func (d *digester) ident(name string) {
	if d.full {
		return
	}
	d.storeIdent(dtokTokIdent, name)
	if !d.full {
		d.lastID = len(d.buf)
	}
}

// text prints the storage as compute_digest_text does.
func (d *digester) text() string {
	var b strings.Builder
	space := false
	for i := 0; i+2 <= len(d.buf); {
		tok := d.tokenAt(i)
		i += 2
		if tok == dtokTokIdent {
			if i+2 > len(d.buf) {
				break
			}
			n := int(d.buf[i]) | int(d.buf[i+1])<<8
			i += 2
			if i+n > len(d.buf) {
				break
			}
			name := string(d.buf[i : i+n])
			i += n
			if n == 0 {
				continue
			}
			if 3*n > 192 {
				// Longer than NAME_LEN once converted to utf8mb3.
				if space {
					b.WriteByte(' ')
					space = false
				}
				b.WriteString("...")
				continue
			}
			if space {
				b.WriteByte(' ')
			}
			b.WriteByte('`')
			b.WriteString(name)
			b.WriteByte('`')
			space = true
			continue
		}
		if space {
			b.WriteByte(' ')
		}
		switch {
		case tok < 256:
			b.WriteByte(byte(tok))
		case digestSpecialText[tok] != "":
			b.WriteString(digestSpecialText[tok])
		default:
			b.WriteString(digestTokenText[tok])
		}
		space = tok != '@'
	}
	return b.String()
}
