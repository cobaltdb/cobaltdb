package catalog

import (
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Prefix-keyed index lookups with predicate recheck (Roadmap #24).
//
// A prefix-keyed index (UNIQUE KEY u (s(3))) stores only the first N
// characters (or bytes for binary columns) of its prefixed key parts. Such an
// index cannot serve covering scans, COUNT(*) index-only fast paths, or
// ordered walks, because the index key omits the value's suffix. However, it
// CAN narrow equality (=), IN (...), and sufficiently long LIKE 'prefix%'
// predicates to a small candidate set of primary keys, which the caller then
// fetches from the table and rechecks against the full WHERE predicate.

// prefixLookupCollationSafe reports whether prefix-truncating a search literal
// commutes with col's collation folding (true for binary/unfolded columns and
// 1-to-1 case/accent folding; false for multi-character expansion collations
// like utf8mb4_unicode_ci where 'ß' folds to 'ss').
func prefixLookupCollationSafe(idx *IndexDef, col *ColumnDef) bool {
	if idx == nil || col == nil {
		return false
	}
	fk := columnFoldKind(col)
	if fk == foldNone {
		return true
	}
	if !idx.Folded {
		return false
	}
	return fk == foldGeneral || fk == foldCase
}

// prefixKeyedIndexCandidates returns all active, visible, non-spatial
// prefix-keyed indexes on tableName in deterministic name order.
func (c *Catalog) prefixKeyedIndexCandidates(tableName string) []*IndexDef {
	var out []*IndexDef
	for _, idx := range c.indexes {
		if idx == nil || idx.Status != IndexActive || idx.Hidden || idx.Spatial || !idx.prefixKeyed() {
			continue
		}
		if !strings.EqualFold(idx.TableName, tableName) || len(idx.Columns) == 0 {
			continue
		}
		if c.indexTrees[idx.Name] == nil {
			continue
		}
		out = append(out, idx)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// findPrefixKeyedIndexName reports the prefix-keyed index name that serves
// where for EXPLAIN, or "" if none applies.
func (c *Catalog) findPrefixKeyedIndexName(tableName string, where query.Expression, args []interface{}) string {
	idxName, _, ok, err := c.prefixKeyedIndexKeys(tableName, where, args)
	if err != nil || !ok {
		return ""
	}
	return idxName
}

// prefixKeyedIndexKeys narrows where using a prefix-keyed index on tableName.
// Returned keys are a sound superset of matching primary keys; callers MUST
// still evaluate the full WHERE predicate on each fetched row.
func (c *Catalog) prefixKeyedIndexKeys(tableName string, where query.Expression, args []interface{}) (idxName string, keys []string, ok bool, err error) {
	table := c.tables[tableName]
	if table == nil || table.Partition != nil || where == nil {
		return "", nil, false, nil
	}
	candidates := c.prefixKeyedIndexCandidates(tableName)
	if len(candidates) == 0 {
		return "", nil, false, nil
	}

	conjuncts := andConjuncts(where)

	// 1. Equality (=) on leading column of any prefix-keyed index (single or composite).
	eqs := c.whereEqualities(tableName, where, args)
	if len(eqs) > 0 {
		for _, idx := range candidates {
			leadColName := idx.Columns[0]
			eq, hasEq := eqs[strings.ToLower(leadColName)]
			if !hasEq || eq.isNull {
				continue
			}
			col := columnByName(table, leadColName)
			if !prefixLookupCollationSafe(idx, col) {
				continue
			}
			coerced, okCoerce := c.coerceIndexSearchValue(tableName, leadColName, eq.value)
			if !okCoerce {
				continue
			}
			// If composite and multiple leading columns have equalities, build
			// the longest matching prefix key; otherwise use leading column lookup.
			if len(idx.Columns) > 1 {
				if matched, used, scanErr := c.scanCompositePrefixKeyed(table, idx, eqs); scanErr != nil {
					return "", nil, false, scanErr
				} else if used {
					return idx.Name, sortedUniqueKeys(matched), true, nil
				}
			}
			matched, used, scanErr := c.useIndexForExactMatch(idx.Name, coerced)
			if scanErr != nil {
				return "", nil, false, scanErr
			}
			if used {
				return idx.Name, sortedUniqueKeys(matched), true, nil
			}
		}
	}

	// 2. IN (...) or LIKE 'prefix%' on a single-column prefix-keyed index.
	for _, idx := range candidates {
		if len(idx.Columns) != 1 {
			continue
		}
		colName := idx.Columns[0]
		col := columnByName(table, colName)
		if !prefixLookupCollationSafe(idx, col) {
			continue
		}
		prefLen := idx.prefixLength(colName)
		if prefLen <= 0 {
			continue
		}
		for _, cj := range conjuncts {
			switch e := cj.(type) {
			case *query.InExpr:
				if e.Not || e.Subquery != nil || e.Compare != 0 || len(e.List) == 0 {
					continue
				}
				id, okID := e.Expr.(*query.Identifier)
				if !okID || !strings.EqualFold(id.Name, colName) {
					continue
				}
				var union []string
				allConst := true
				for _, item := range e.List {
					v, okV := evalPartitionConstExpr(item, args)
					if !okV {
						allConst = false
						break
					}
					if v == nil {
						continue
					}
					coerced, okC := c.coerceIndexSearchValue(tableName, colName, v)
					if !okC {
						allConst = false
						break
					}
					matched, used, scanErr := c.useIndexForExactMatch(idx.Name, coerced)
					if scanErr != nil {
						return "", nil, false, scanErr
					}
					if !used {
						allConst = false
						break
					}
					union = append(union, matched...)
				}
				if allConst {
					return idx.Name, sortedUniqueKeys(union), true, nil
				}

			case *query.LikeExpr:
				if e.Not || e.Escape != nil {
					continue
				}
				id, okID := e.Expr.(*query.Identifier)
				if !okID || !strings.EqualFold(id.Name, colName) {
					continue
				}
				patVal, okP := evalPartitionConstExpr(e.Pattern, args)
				if !okP || patVal == nil {
					continue
				}
				pat, isStr := patVal.(string)
				if !isStr {
					continue
				}
				litPrefix, okLit := likeLiteralPrefix(pat)
				if !okLit {
					continue
				}
				// Exact prefix lookup is sound whenever the LIKE literal prefix
				// is at least as long as the index's prefix length.
				var litLen int
				if binaryStringColumn(col) || (col.SQLType == "" && strings.EqualFold(col.Type, "BLOB")) {
					litLen = len(litPrefix)
				} else {
					litLen = utf8.RuneCountInString(litPrefix)
				}
				if litLen < prefLen {
					continue
				}
				matched, used, scanErr := c.useIndexForExactMatch(idx.Name, litPrefix)
				if scanErr != nil {
					return "", nil, false, scanErr
				}
				if used {
					return idx.Name, sortedUniqueKeys(matched), true, nil
				}
			}
		}
	}

	return "", nil, false, nil
}

// likeLiteralPrefix extracts the unescaped leading literal prefix of a LIKE
// pattern (stopping at the first unescaped '%' or '_'). Returns ("", false) if
// the pattern starts with a wildcard or contains escape backslashes we don't
// unescape.
func likeLiteralPrefix(pat string) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(pat); i++ {
		switch pat[i] {
		case '%', '_':
			return b.String(), b.Len() > 0
		case '\\':
			if i+1 < len(pat) {
				i++
				b.WriteByte(pat[i])
			} else {
				return "", false
			}
		default:
			b.WriteByte(pat[i])
		}
	}
	return b.String(), b.Len() > 0
}

// scanCompositePrefixKeyed scans a composite prefix-keyed index using all
// contiguous leading column equalities available in eqs.
func (c *Catalog) scanCompositePrefixKeyed(table *TableDef, idx *IndexDef, eqs map[string]compositeEquality) ([]string, bool, error) {
	tree := c.indexTrees[idx.Name]
	if tree == nil {
		return nil, false, nil
	}
	var parts []string
	for _, colName := range idx.Columns {
		eq, ok := eqs[strings.ToLower(colName)]
		if !ok || eq.isNull {
			break
		}
		col := columnByName(table, colName)
		if !prefixLookupCollationSafe(idx, col) {
			break
		}
		coerced, okC := c.coerceIndexSearchValue(table.Name, colName, eq.value)
		if !okC {
			break
		}
		parts = append(parts, indexColumnKey(idx, col, coerced))
	}
	if len(parts) < 2 {
		return nil, false, nil
	}

	fullCompositeUnique := idx.Unique && len(parts) == len(idx.Columns)
	if fullCompositeUnique {
		exactKey := strings.Join(parts, "\x00")
		pkData, err := tree.Get([]byte(exactKey))
		if err != nil {
			return nil, true, nil
		}
		return []string{string(pkData)}, true, nil
	}

	prefix := strings.Join(parts, "\x00") + "\x00"
	iter, err := tree.Scan([]byte(prefix), []byte(prefix+"\xff"))
	if err != nil {
		return nil, false, err
	}
	defer iter.Close()
	var out []string
	for iter.HasNext() {
		_, pk, iterErr := iter.Next()
		if iterErr != nil {
			return nil, false, iterErr
		}
		out = append(out, string(pk))
	}
	return out, true, nil
}
