package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// Rows of a numeric primary key written with a string value ('7' into an
// INTEGER key) were keyed as text ("S:7") by earlier versions, while the
// row holds 7, so lookups by the key never find them; an INSERT leaving
// out a primary key with a DEFAULT keyed the row by a generated number
// while it held the default (defaultPrimaryKeyKey). CHECK TABLE reports
// rows not stored under their value's key and REINDEX / REPAIR TABLE moves
// them there (rekeyNumericPrimaryKeysLocked). Earlier versions also keyed
// a row of a text primary key given NULL (or left out) by a generated
// number while the row held that number as text ('1' under key 1): such a
// key is not a text key, which every other row of a text primary key has
// ("S:value"), and the row moves to "S:" + its value.

// numericPrimaryKeyColumn is the column of a table's single numeric
// primary key, or -1.
func numericPrimaryKeyColumn(table *TableDef) int {
	if len(table.PrimaryKey) != 1 || table.Partition != nil {
		return -1
	}
	ci := table.GetColumnIndex(table.PrimaryKey[0])
	if ci < 0 {
		return -1
	}
	switch table.Columns[ci].Type {
	case "INTEGER", "BOOLEAN", "REAL":
		return ci
	}
	return -1
}

// misplacedPrimaryKey returns the key a row stored under key should have
// when it is a text key of a numeric primary key value.
func misplacedPrimaryKey(table *TableDef, ci int, key, data []byte) (string, bool) {
	row, _, err := decodeLiveRow(data, len(table.Columns))
	if err != nil || ci >= len(row) || row[ci] == nil {
		return "", false
	}
	v := numericPrimaryKeyValue(&table.Columns[ci], row[ci])
	if s, isText := v.(string); isText {
		f, ok := toFloat64(s)
		if !ok {
			return "", false
		}
		v = f
	}
	want, ok := formatKeyComponent(v) // int64 keys exactly, past 2^53 too
	if !ok {
		return "", false
	}
	return want, want != string(key)
}

// textPrimaryKeyColumn is the column of a table's single text primary
// key (CHAR, VARCHAR, TEXT; see columnStoresText), or -1.
func textPrimaryKeyColumn(table *TableDef) int {
	if len(table.PrimaryKey) != 1 || table.Partition != nil {
		return -1
	}
	ci := table.GetColumnIndex(table.PrimaryKey[0])
	if ci < 0 || !columnStoresText(&table.Columns[ci]) {
		return -1
	}
	return ci
}

// misplacedTextPrimaryKey returns the key a row of a text primary key
// stored under a key that is not a text key should have.
func misplacedTextPrimaryKey(table *TableDef, ci int, key, data []byte) (string, bool) {
	if strings.HasPrefix(string(key), "S:") {
		return "", false
	}
	row, live, err := decodeLiveRow(data, len(table.Columns))
	if err != nil || !live || ci >= len(row) {
		return "", false
	}
	s, ok := toString(row[ci])
	if !ok {
		return "", false
	}
	return "S:" + s, true
}

// misplacedKey dispatches to the numeric or the text check.
func misplacedKey(table *TableDef, key, data []byte) (string, bool) {
	if ci := numericPrimaryKeyColumn(table); ci >= 0 {
		return misplacedPrimaryKey(table, ci, key, data)
	}
	if ci := textPrimaryKeyColumn(table); ci >= 0 {
		return misplacedTextPrimaryKey(table, ci, key, data)
	}
	return "", false
}

// misplacedPrimaryKeyProblems lists, for CHECK TABLE, rows not stored
// under their primary key value's key.
func misplacedPrimaryKeyProblems(table *TableDef, tree btree.TreeStore) ([]string, error) {
	if numericPrimaryKeyColumn(table) < 0 && textPrimaryKeyColumn(table) < 0 {
		return nil, nil
	}
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var problems []string
	for iter.HasNext() {
		key, data, err := iter.Next()
		if err != nil {
			return nil, err
		}
		if want, bad := misplacedKey(table, key, data); bad {
			problems = append(problems, fmt.Sprintf("row %q is not stored under its primary key %q; run REPAIR TABLE", key, want))
		}
	}
	return problems, nil
}

// rekeyNumericPrimaryKeysLocked moves rows keyed as text under a numeric
// primary key to their number's key. A row whose number's key is taken is
// left where it is (CHECK TABLE keeps reporting it). Returns the number
// of rows moved.
func (c *Catalog) rekeyNumericPrimaryKeysLocked(table *TableDef, tree btree.TreeStore) (int, error) {
	if numericPrimaryKeyColumn(table) < 0 && textPrimaryKeyColumn(table) < 0 {
		return 0, nil
	}
	type move struct {
		from, to string
		data     []byte
	}
	var moves []move
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return 0, err
	}
	for iter.HasNext() {
		key, data, err := iter.Next()
		if err != nil {
			iter.Close()
			return 0, err
		}
		if want, bad := misplacedKey(table, key, data); bad {
			moves = append(moves, move{from: string(key), to: want, data: append([]byte(nil), data...)})
		}
	}
	iter.Close()
	moved := 0
	for _, m := range moves {
		if existing, err := tree.Get([]byte(m.to)); err == nil && existing != nil {
			continue // the number's key is taken: a duplicate to resolve by hand
		}
		if err := tree.Put([]byte(m.to), m.data); err != nil {
			return moved, err
		}
		if err := tree.Delete([]byte(m.from)); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, nil
}
