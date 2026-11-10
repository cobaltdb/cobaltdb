package catalog

import (
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// `WHERE company_id = ? [AND status = ?] ORDER BY created_at DESC LIMIT n`
// with an index (company_id, [status,] created_at): the latest rows of one
// tenant. It read every row of the tenant and sorted them (76 ms for
// 50,000 rows). compositeOrderedCandidates walks the index range of the
// equalities' prefix in the ORDER BY column's order (its keys sort like
// the values for text columns, DATETIME included) and stops when n+offset
// rows pass the WHERE. Within the prefix, NULLs ("\x01NULL\x01") sort
// before every string, first ASC and last DESC as in MySQL, and ties come
// in row-key order (reversed DESC, MySQL's backward index scan).

func (c *Catalog) compositeOrderedCandidates(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) ([]string, bool) {
	col, desc, want, ok := c.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok || stmt.Where == nil || col.Type != "TEXT" || stmt.OrderBy[0].NullsSpecified ||
		enumValues(col.SQLType) != nil || columnFolds(col) {
		return nil, false
	}
	where := unqualifyIndexExpr(stmt.Where, table.Name, []string{stmt.From.Alias})
	eqs := c.whereEqualities(table.Name, where, args)
	if len(eqs) == 0 {
		return nil, false
	}
	// The index whose leading columns the equalities fix, followed by the
	// ORDER BY column; the longest prefix wins.
	names := make([]string, 0, 4)
	for name, idx := range c.indexes {
		if idx.TableName == table.Name {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	bestName, bestK := "", 0
	for _, name := range names {
		idx := c.indexes[name]
		if idx.Status != IndexActive || len(idx.Columns) < 2 {
			continue
		}
		k := 0
		for _, ic := range idx.Columns {
			eq, fixed := eqs[strings.ToLower(ic)]
			if !fixed || !indexServesColumn(table, idx, ic) || query.IsFunctionalKeyPart(ic) || (eq.isNull && !indexHoldsNulls(idx)) {
				break
			}
			k++
		}
		if k == 0 || k >= len(idx.Columns) || !strings.EqualFold(idx.Columns[k], col.Name) {
			continue
		}
		// Every row of the prefix needs an entry: NULLs in the ORDER BY
		// column or after it are only there in an index that holds them.
		if !indexHoldsNulls(idx) && !columnsNotNull(table, idx.Columns[k:]) {
			continue
		}
		if k > bestK {
			bestName, bestK = name, k
		}
	}
	if bestName == "" {
		return nil, false
	}
	idx := c.indexes[bestName]
	idxTree, ok := c.indexTrees[bestName].(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
		Get(key []byte) ([]byte, error)
		Size() int
	})
	if !ok {
		return nil, false
	}
	tableTree, ok := c.tableTrees[table.Name]
	if !ok {
		return nil, false
	}
	tableTree = c.tableTreeForRead(table.Name, tableTree)
	parts := make([]string, bestK)
	for i := 0; i < bestK; i++ {
		ic := idx.Columns[i]
		parts[i] = indexColumnKey(idx, columnByName(table, ic), eqs[strings.ToLower(ic)].value)
	}
	prefix := strings.Join(parts, "\x00") + "\x00"
	// The ORDER BY column's parts must sort like its values: strings and
	// NULLs only (a number stored in the text column would sort apart).
	from := prefix
	if desc {
		from = prefix + "\xff"
	}
	batch := want * 2
	if batch < 64 {
		batch = 64
	}
	limit := idxTree.Size()/2 + want // past this the full read is as cheap
	var out []string
	scanned := 0
	for len(out) < want {
		keys, err := idxTree.KeysPage(from, batch, desc)
		if err != nil {
			return nil, false
		}
		if len(keys) == 0 {
			break
		}
		done := false
		for _, k := range keys {
			if !strings.HasPrefix(k, prefix) {
				done = true // past the prefix's range
				break
			}
			rest := k[len(prefix):]
			if !strings.HasPrefix(rest, "S:") && !strings.HasPrefix(rest, typeTaggedKey(nil)) {
				return nil, false // a non-string value: keys do not sort like values
			}
			scanned++
			rowKey, err := idxTree.Get([]byte(k))
			if err != nil {
				continue // removed since it was listed
			}
			value, err := tableTree.Get(rowKey)
			if err != nil {
				continue
			}
			row, live, err := decodeLiveRow(value, len(table.Columns))
			if err != nil {
				return nil, false
			}
			matched := live
			if live {
				if matched, err = evaluateWhere(c, row, table.Columns, stmt.Where, args); err != nil {
					return nil, false
				}
			}
			if matched {
				out = append(out, string(rowKey))
				if len(out) >= want {
					break
				}
			}
		}
		if done || len(out) >= want {
			break
		}
		if scanned > limit {
			return nil, false
		}
		from = keys[len(keys)-1]
		if batch < 4096 {
			batch *= 2
		}
	}
	// In row-key order, as the scan expects them: it sorts them stably and
	// reverses ties for a backward walk (indexBackwardTies).
	return sortedUniqueKeys(out), true
}
