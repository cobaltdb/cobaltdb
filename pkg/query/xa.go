package query

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// XID is an XA transaction identifier: gtrid [, bqual [, formatID]], the
// first two strings (or hex literals) of up to 64 bytes, formatID 1 by
// default.
type XID struct {
	Gtrid    string
	Bqual    string
	FormatID int64
}

// Key identifies the transaction branch.
func (x XID) Key() string {
	return strconv.FormatInt(x.FormatID, 10) + ":" + strconv.Itoa(len(x.Gtrid)) + ":" + x.Gtrid + x.Bqual
}

// XAStmt is MySQL's XA statement: Action is START (XA BEGIN too), END,
// PREPARE, COMMIT, ROLLBACK or RECOVER. Unsupported marks the JOIN, RESUME
// and SUSPEND forms, which MySQL parses and refuses (1398).
type XAStmt struct {
	Action      string
	XID         XID
	OnePhase    bool // XA COMMIT ... ONE PHASE
	ConvertXID  bool // XA RECOVER CONVERT XID
	Unsupported bool
}

func (s *XAStmt) nodeType() string { return "XAStmt" }
func (s *XAStmt) statementNode()   {}

func (p *Parser) parseXA() (*XAStmt, error) {
	p.advance() // XA
	word := strings.ToUpper(p.current().Literal)
	stmt := &XAStmt{Action: word}
	switch word {
	case "START", "BEGIN":
		stmt.Action = "START"
	case "END", "PREPARE", "COMMIT", "ROLLBACK":
	case "RECOVER":
		p.advance()
		if isKeywordIdentifier(p.current(), "CONVERT") {
			p.advance()
			if !isKeywordIdentifier(p.current(), "XID") {
				return nil, errors.New("expected XID after CONVERT")
			}
			p.advance()
			stmt.ConvertXID = true
		}
		return stmt, p.endOfXA()
	default:
		return nil, errors.New("expected START, BEGIN, END, PREPARE, COMMIT, ROLLBACK or RECOVER after XA")
	}
	p.advance()
	xid, err := p.parseXID()
	if err != nil {
		return nil, err
	}
	stmt.XID = xid
	switch {
	case stmt.Action == "START" && (xaWord(p.current(), "JOIN") || isKeywordIdentifier(p.current(), "RESUME")):
		p.advance()
		stmt.Unsupported = true
	case stmt.Action == "END" && isKeywordIdentifier(p.current(), "SUSPEND"):
		p.advance()
		if xaWord(p.current(), "FOR") {
			p.advance()
			if !isKeywordIdentifier(p.current(), "MIGRATE") {
				return nil, errors.New("expected MIGRATE")
			}
			p.advance()
		}
		stmt.Unsupported = true
	case stmt.Action == "COMMIT" && isKeywordIdentifier(p.current(), "ONE"):
		p.advance()
		if !isKeywordIdentifier(p.current(), "PHASE") {
			return nil, errors.New("expected PHASE after ONE")
		}
		p.advance()
		stmt.OnePhase = true
	}
	return stmt, p.endOfXA()
}

func (p *Parser) endOfXA() error {
	if p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		return fmt.Errorf("unexpected %s in XA statement", p.current().Literal)
	}
	return nil
}

// parseXID reads gtrid [, bqual [, formatID]].
func (p *Parser) parseXID() (XID, error) {
	xid := XID{FormatID: 1}
	part := func() (string, error) {
		e, err := p.parsePrimary()
		if err != nil {
			return "", err
		}
		s, ok := e.(*StringLiteral)
		if !ok {
			return "", errors.New("an XID part is a string")
		}
		if len(s.Value) > 64 {
			return "", errors.New("XAER_INVAL: Invalid arguments (or unsupported command)")
		}
		return s.Value, nil
	}
	var err error
	if xid.Gtrid, err = part(); err != nil {
		return xid, err
	}
	if !p.match(TokenComma) {
		return xid, nil
	}
	if xid.Bqual, err = part(); err != nil {
		return xid, err
	}
	if !p.match(TokenComma) {
		return xid, nil
	}
	tok := p.current()
	if tok.Type != TokenNumber {
		return xid, errors.New("an XID format ID is a number")
	}
	n, err := strconv.ParseInt(tok.Literal, 10, 64)
	if err != nil || n < 0 {
		return xid, errors.New("an XID format ID is a number")
	}
	p.advance()
	xid.FormatID = n
	return xid, nil
}

// xaWord reports whether tok is the word w, keyword or not.
func xaWord(tok Token, w string) bool {
	return tok.Type != TokenString && strings.EqualFold(tok.Literal, w)
}
