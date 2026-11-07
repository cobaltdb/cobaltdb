package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// Rows of a numeric primary key written with a string value ('7' into an
// INTEGER key) were keyed as text ("S:7") by earlier versions, while the
// row holds 7, so lookups by the key never find them. CHECK TABLE reports
// such rows and REINDEX / REPAIR TABLE moves them to their number's key
// (rekeyNumericPrimaryKeysLocked).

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
	if !strings.HasPrefix(string(key), "S:") {
		return "", false
	}
	row, _, err := decodeLiveRow(data, len(table.Columns))
	if err != nil || ci >= len(row) || row[ci] == nil {
		return "", false
	}
	v := numericPrimaryKeyValue(&table.Columns[ci], row[ci])
	f, ok := toFloat64(v)
	if !ok {
		return "", false
	}
	want, _, _ := formatFloatKey(f)
	return want, want != string(key)
}

// misplacedPrimaryKeyProblems lists, for CHECK TABLE, rows keyed as text
// under a numeric primary key.
func misplacedPrimaryKeyProblems(table *TableDef, tree btree.TreeStore) ([]string, error) {
	ci := numericPrimaryKeyColumn(table)
	if ci < 0 {
		return nil, nil
	}
	start, end := []byte("S:"), []byte("S;")
	iter, err := tree.Scan(start, end)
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
		if want, bad := misplacedPrimaryKey(table, ci, key, data); bad {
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
	ci := numericPrimaryKeyColumn(table)
	if ci < 0 {
		return 0, nil
	}
	type move struct {
		from, to string
		data     []byte
	}
	var moves []move
	iter, err := tree.Scan([]byte("S:"), []byte("S;"))
	if err != nil {
		return 0, err
	}
	for iter.HasNext() {
		key, data, err := iter.Next()
		if err != nil {
			iter.Close()
			return 0, err
		}
		if want, bad := misplacedPrimaryKey(table, ci, key, data); bad {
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
