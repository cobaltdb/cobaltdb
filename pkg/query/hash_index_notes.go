package query

import "strings"

// HashIndexNote is MySQL's note 3502 for an index declared USING HASH,
// which InnoDB builds as a B-tree.
var HashIndexNote = &DeprecationWarning{Code: 3502, Msg: "This storage engine does not support the HASH index algorithm, storage engine default was used instead."}

// HashIndexNotes counts the USING HASH index types of a CREATE TABLE,
// ALTER TABLE or CREATE INDEX statement's text: MySQL notes each (3502).
func HashIndexNotes(sql string) int {
	if len(sql) > maxSQLInputBytes || !strings.Contains(strings.ToUpper(sql), "HASH") {
		return 0
	}
	toks, err := Tokenize(sql)
	if err != nil {
		return 0
	}
	n := 0
	for i := 0; i+1 < len(toks); i++ {
		if toks[i].Type == TokenUsing && !toks[i+1].Quoted && toks[i+1].Type != TokenString && strings.EqualFold(toks[i+1].Literal, "HASH") {
			n++
		}
	}
	return n
}
