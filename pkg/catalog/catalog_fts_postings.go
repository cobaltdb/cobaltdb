package catalog

import (
	"sort"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ftsPostingsCache holds the runtime inverted-index postings for one FTS index,
// stored in Catalog.ftsPostings so FTSIndexDef stays value-copyable.
type ftsPostingsCache struct {
	mu        sync.RWMutex
	postings  map[string][]string
	docs      int
	ready     bool
	tableVer  uint64
	globalVer uint64
	// commits is the table's applyGuard commit count the postings were
	// built at: a commit of one row with no index update (the single-write
	// path of CommitTransaction) applies without an applyGuard version
	// bump, so the versions alone let MATCH miss rows written since.
	commits uint64
}

func (c *Catalog) ftsPostingsCacheFor(name string) *ftsPostingsCache {
	if v, ok := c.ftsPostings.Load(name); ok {
		return v.(*ftsPostingsCache)
	}
	v, _ := c.ftsPostings.LoadOrStore(name, &ftsPostingsCache{})
	return v.(*ftsPostingsCache)
}

// FTSIndexPrunes returns the number of MATCH ... AGAINST predicates whose
// candidate rows were pruned via a live FULLTEXT inverted postings index.
func (c *Catalog) FTSIndexPrunes() int64 {
	return c.ftsIndexPrunes.Load()
}

// positiveMatchExpr extracts a MatchExpr from e when e can only be true for
// rows with positive full-text relevance: bare MATCH(...) AGAINST(...),
// MATCH(...) > c (c >= 0), MATCH(...) >= c (c > 0), MATCH(...) != 0 (and their
// symmetric operand orders).
func (c *Catalog) positiveMatchExpr(e query.Expression, args []interface{}) *query.MatchExpr {
	if m, ok := e.(*query.MatchExpr); ok {
		return m
	}
	be, ok := e.(*query.BinaryExpr)
	if !ok {
		return nil
	}
	var m *query.MatchExpr
	var valExpr query.Expression
	op := be.Operator
	if lm, ok := be.Left.(*query.MatchExpr); ok {
		m, valExpr = lm, be.Right
	} else if rm, ok := be.Right.(*query.MatchExpr); ok {
		m, valExpr = rm, be.Left
		switch op {
		case query.TokenGt:
			op = query.TokenLt
		case query.TokenGte:
			op = query.TokenLte
		case query.TokenLt:
			op = query.TokenGt
		case query.TokenLte:
			op = query.TokenGte
		}
	} else {
		return nil
	}
	v := c.extractLiteralValue(valExpr, args)
	if v == nil {
		return nil
	}
	f, ok := toFloat64(v)
	if !ok {
		return nil
	}
	switch op {
	case query.TokenGt:
		if f >= 0 {
			return m
		}
	case query.TokenGte:
		if f > 0 {
			return m
		}
	case query.TokenNeq:
		if f == 0 {
			return m
		}
	}
	return nil
}

// matchFTSIndexFor finds the FULLTEXT index on tableName matching m.Columns
// (same columns in order, case-insensitive) and returns the index plus its parser.
func (c *Catalog) matchFTSIndexFor(tableName string, m *query.MatchExpr) (*FTSIndexDef, ftsParser) {
	if m == nil || len(m.Columns) == 0 {
		return nil, 0
	}
	names := make([]string, len(m.Columns))
	for i, e := range m.Columns {
		switch x := e.(type) {
		case *query.Identifier:
			names[i] = x.Name
		case *query.QualifiedIdentifier:
			names[i] = x.Column
		default:
			return nil, 0
		}
	}
	var matched *FTSIndexDef
	for _, idx := range c.ftsIndexes {
		if idx == nil || !strings.EqualFold(idx.TableName, tableName) || len(idx.Columns) != len(names) {
			continue
		}
		same := true
		for i, col := range idx.Columns {
			if !strings.EqualFold(col, names[i]) {
				same = false
				break
			}
		}
		if same && (matched == nil || idx.Name < matched.Name) {
			matched = idx
		}
	}
	if matched == nil {
		return nil, 0
	}
	var parser ftsParser
	if strings.EqualFold(matched.Parser, "ngram") {
		parser = ftsNgramTokenSize
	}
	return matched, parser
}

// ensureFTSPostings returns a live, version-verified inverted postings map
// (folded token -> sorted unique row keys) for idx. The postings cache is
// lazily built on first search and automatically rebuilt after any committed
// mutation to table (tracked via applyGuard versions). When an MVCC read
// snapshot is bound or a commit is actively applying, ok is false so the query
// falls back cleanly to scanning its snapshot.
func (c *Catalog) ensureFTSPostings(idx *FTSIndexDef, table *TableDef, parser ftsParser) (map[string][]string, int, bool) {
	if idx == nil || table == nil || table.Partition != nil || table.Type == "foreign" {
		return nil, 0, false
	}
	rawTree, exists := c.tableTrees[table.Name]
	if !exists || rawTree == nil {
		return nil, 0, false
	}
	if bt, ok := rawTree.(*btree.BTree); ok && bt.HasBoundSnapshot() {
		return nil, 0, false
	}
	tblGuard := c.applyGuardFor(strings.ToLower(table.Name))
	globGuard := c.applyGuardFor("")
	if tblGuard.active.Load() != 0 || globGuard.active.Load() != 0 {
		return nil, 0, false
	}

	tVer := tblGuard.version.Load()
	gVer := globGuard.version.Load()
	tCommits := tblGuard.commits.Load()
	cache := c.ftsPostingsCacheFor(idx.Name)

	// Fast path: check cached postings under RLock.
	cache.mu.RLock()
	if cache.ready && cache.tableVer == tVer && cache.globalVer == gVer && cache.commits == tCommits {
		postings := cache.postings
		docs := cache.docs
		cache.mu.RUnlock()
		return postings, docs, true
	}
	cache.mu.RUnlock()

	// Slow path: rebuild under Lock with double-check.
	cache.mu.Lock()
	defer cache.mu.Unlock()

	if tblGuard.active.Load() != 0 || globGuard.active.Load() != 0 {
		return nil, 0, false
	}
	tVer1 := tblGuard.version.Load()
	gVer1 := globGuard.version.Load()
	// Read before the scan: commits count after their tree writes, so a
	// commit counted by now is in the scan, and a later one changes it.
	tCommits1 := tblGuard.commits.Load()
	if cache.ready && cache.tableVer == tVer1 && cache.globalVer == gVer1 && cache.commits == tCommits1 {
		return cache.postings, cache.docs, true
	}

	colIndices := make([]int, len(idx.Columns))
	for i, colName := range idx.Columns {
		ci := table.GetColumnIndex(colName)
		if ci < 0 || ci >= len(table.Columns) {
			return nil, 0, false
		}
		colIndices[i] = ci
	}

	iter, err := scanUnordered(rawTree)
	if err != nil {
		return nil, 0, false
	}
	defer iter.Close()

	postings := make(map[string][]string)
	docCount := 0
	for iter.HasNext() {
		kBytes, valBytes, iterErr := iter.Next()
		if iterErr != nil {
			return nil, 0, false
		}
		if kBytes == nil {
			break
		}
		row, live, decErr := decodeLiveRow(valBytes, len(table.Columns))
		if decErr != nil || !live {
			continue
		}
		docCount++
		rowKey := string(kBytes)
		seen := make(map[string]struct{}, 16)
		for _, ci := range colIndices {
			if ci >= len(row) || row[ci] == nil {
				continue
			}
			for _, w := range parser.words(ValueToStringKey(row[ci])) {
				if !parser.indexed(w) {
					continue
				}
				if _, dup := seen[w]; dup {
					continue
				}
				seen[w] = struct{}{}
				postings[w] = append(postings[w], rowKey)
			}
		}
	}
	for w, list := range postings {
		sort.Strings(list)
		postings[w] = list
	}

	// Only cache if no commit ran concurrently during the scan.
	if tblGuard.active.Load() == 0 && globGuard.active.Load() == 0 &&
		tblGuard.version.Load() == tVer1 && globGuard.version.Load() == gVer1 &&
		tblGuard.commits.Load() == tCommits1 {
		cache.postings = postings
		cache.docs = docCount
		cache.tableVer = tVer1
		cache.globalVer = gVer1
		cache.commits = tCommits1
		cache.ready = true
		return postings, docCount, true
	}
	return nil, 0, false
}

// intersectSortedStrings returns the intersection of two sorted unique string slices.
func intersectSortedStrings(a, b []string) []string {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	out := make([]string, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] == b[j] {
			out = append(out, a[i])
			i++
			j++
		} else if a[i] < b[j] {
			i++
		} else {
			j++
		}
	}
	return out
}

// ftsCandidateKeys uses a live FULLTEXT inverted postings index to return a
// conservative superset of committed row keys that can satisfy m. Callers
// merge any pending transaction writes (complete=false) and run full
// evalMatchExpr on each candidate, preserving exact InnoDB semantics.
func (c *Catalog) ftsCandidateKeys(tableName string, m *query.MatchExpr, args []interface{}) ([]string, bool, error) {
	if m == nil || m.Pattern == nil {
		return nil, false, nil
	}
	table := c.tables[tableName]
	if table == nil {
		return nil, false, nil
	}
	idx, parser := c.matchFTSIndexFor(table.Name, m)
	if idx == nil {
		return nil, false, nil
	}
	if len(unqualifiedColumnNames(m.Pattern)) > 0 || hasSubqueriesInExpr(m.Pattern) {
		return nil, false, nil
	}
	pv, err := evaluateExpression(c, nil, nil, m.Pattern, args)
	if err != nil {
		return nil, false, nil
	}
	if pv == nil {
		c.ftsIndexPrunes.Add(1)
		return []string{}, true, nil
	}
	pattern := ValueToStringKey(pv)

	postings, docCount, ok := c.ensureFTSPostings(idx, table, parser)
	if !ok {
		return nil, false, nil
	}

	var candidates []string
	if !strings.HasPrefix(strings.ToUpper(m.Mode), "BOOLEAN") {
		// Natural language mode (and query expansion): row must contain at least
		// one indexed word from pattern.
		terms := ftsSearchTerms(pattern, m.Mode, parser)
		if len(terms) == 0 {
			c.ftsIndexPrunes.Add(1)
			return []string{}, true, nil
		}
		for _, t := range terms {
			candidates = append(candidates, postings[t.word]...)
		}
		candidates = sortedUniqueKeys(candidates)
	} else {
		// BOOLEAN MODE:
		// 1) Required ('+') simple words or phrases -> intersect their postings.
		// 2) Otherwise if all top-level terms are simple non-prefix, non-negated
		//    words -> union their postings.
		// 3) Exotic shapes (prefix wildcards, parenthesized groups, negation-only)
		//    fall back to full table scan.
		terms := parseFTSBoolean(pattern, parser)
		var reqWords []string
		hasRequired := false
		allSimpleOptional := len(terms) > 0
		var optWords []string
		for i := range terms {
			t := &terms[i]
			switch t.op {
			case '+':
				hasRequired = true
				allSimpleOptional = false
				switch {
				case t.group != nil || t.prefix:
					// Required group/prefix cannot be narrowed directly, though
					// any sibling required simple word still narrows safely.
				case t.phrase != nil:
					indexedInPhrase := 0
					for _, w := range t.phrase {
						if parser.indexed(w) {
							reqWords = append(reqWords, w)
							indexedInPhrase++
						}
					}
					if indexedInPhrase == 0 {
						// Required phrase with no indexed word matches nothing.
						c.ftsIndexPrunes.Add(1)
						return []string{}, true, nil
					}
				default:
					if !parser.indexed(t.word) {
						// Required unindexed word matches nothing in InnoDB.
						c.ftsIndexPrunes.Add(1)
						return []string{}, true, nil
					}
					reqWords = append(reqWords, t.word)
				}
			case '-':
				allSimpleOptional = false
			default:
				if t.group != nil || t.prefix || t.phrase != nil {
					allSimpleOptional = false
				} else if parser.indexed(t.word) {
					optWords = append(optWords, t.word)
				}
			}
		}

		if hasRequired {
			if len(reqWords) == 0 {
				return nil, false, nil
			}
			// Intersect starting from the smallest posting list.
			sort.Slice(reqWords, func(i, j int) bool {
				return len(postings[reqWords[i]]) < len(postings[reqWords[j]])
			})
			cur := postings[reqWords[0]]
			if len(cur) == 0 {
				c.ftsIndexPrunes.Add(1)
				return []string{}, true, nil
			}
			cur = append([]string(nil), cur...)
			for _, w := range reqWords[1:] {
				cur = intersectSortedStrings(cur, postings[w])
				if len(cur) == 0 {
					c.ftsIndexPrunes.Add(1)
					return []string{}, true, nil
				}
			}
			candidates = cur
		} else if allSimpleOptional {
			if len(optWords) == 0 {
				c.ftsIndexPrunes.Add(1)
				return []string{}, true, nil
			}
			for _, w := range optWords {
				candidates = append(candidates, postings[w]...)
			}
			candidates = sortedUniqueKeys(candidates)
		} else {
			return nil, false, nil
		}
	}

	// If more than half the table matches (e.g. a very frequent token on a
	// non-trivial table), a sequential scan is cheaper than random lookups.
	if docCount >= 64 && len(candidates) > docCount/2 {
		return nil, false, nil
	}
	c.ftsIndexPrunes.Add(1)
	return candidates, true, nil
}
