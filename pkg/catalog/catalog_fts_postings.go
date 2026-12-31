package catalog

import (
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ftsPostingsCache holds the runtime inverted-index postings for one FTS index,
// stored in Catalog.ftsPostings so FTSIndexDef stays value-copyable.
//
// The postings are built once by a scan of the table and then kept current
// by a write observer on the table's tree (btree.AddWriteObserver): every
// row the tree stores has its words recorded in delta, which the next
// MATCH folds into postings. They are a superset of the words of the rows
// the tree holds: a deleted or changed row keeps its old words until a
// rebuild (callers check every candidate against the row), and a rebuild
// comes once writes since the last one pass the rows counted
// (ftsChurnRebuild), so stale keys stay bounded.
type ftsPostingsCache struct {
	mu sync.RWMutex // postings, keys, sortedN, extra, docs, bytes, ready, tree, cols, ncols, parser, oversizeAt, obsID
	// postings maps a word to the sorted positions in keys of the rows
	// holding it: four bytes an entry, where a key string was sixteen
	// (1M rows of 25 words passed the bound). keys[:sortedN] are the
	// build's row keys in key order, so positions there order like keys;
	// keys folded in later are appended and found through extra.
	postings map[string][]uint32
	keys     []string
	sortedN  int
	extra    map[string]uint32
	docs     int
	bytes    int64
	ready    bool
	tree     *btree.BTree
	cols     []int
	ncols    int
	parser   ftsParser
	obsID    uint64
	// oversizeAt is when a build passed ftsPostingsMaxBytes; no build is
	// tried again for ftsOversizeRetry.
	oversizeAt time.Time

	// dmu guards what the write observer changes. Writers take it alone
	// (never mu), so a long build or MATCH does not hold commits back.
	dmu       sync.Mutex
	recording bool
	gen       uint64               // bumped by each build: words of an older config are dropped
	delta     map[string]*[]string // a pointer: assigning a map's string key again stores the new string, which may alias the tree's buffer
	deltaN    int                  // keys in delta
	churn     int                  // writes observed since the build
	overflow  bool
	dcols     []int
	dncols    int
	dparser   ftsParser
}

// ftsPostingsMaxBytes bounds one index's postings (an estimate: words,
// key strings and slice entries). Past it the index serves no pruning and
// MATCH scans, as without postings.
var ftsPostingsMaxBytes atomic.Int64

func init() { ftsPostingsMaxBytes.Store(256 << 20) }

// SetFTSPostingsMaxBytes sets the bound of one full-text index's in-memory
// postings (n <= 0: no bound) and returns the previous one.
func SetFTSPostingsMaxBytes(n int64) int64 { return ftsPostingsMaxBytes.Swap(n) }

const (
	ftsOversizeRetry = time.Minute
	// ftsChurnSlack is added to the rows counted at the build to give
	// the writes a cache absorbs before it is rebuilt.
	ftsChurnSlack = 4096
	// ftsEntryBytes estimates a posting entry (a position), ftsKeyBytes a
	// row key beyond its text (its string header; an appended key's map
	// entry adds ftsExtraBytes) and ftsWordBytes a word's map entry and
	// slice header beyond its text.
	ftsEntryBytes = 4
	ftsKeyBytes   = 16
	ftsExtraBytes = 48
	ftsWordBytes  = 64
)

func (c *Catalog) ftsPostingsCacheFor(name string) *ftsPostingsCache {
	if v, ok := c.ftsPostings.Load(name); ok {
		return v.(*ftsPostingsCache)
	}
	v, _ := c.ftsPostings.LoadOrStore(name, &ftsPostingsCache{})
	return v.(*ftsPostingsCache)
}

// dropFTSPostings forgets an index's postings and detaches its observer.
func (c *Catalog) dropFTSPostings(name string) {
	v, ok := c.ftsPostings.LoadAndDelete(name)
	if !ok {
		return
	}
	cache := v.(*ftsPostingsCache)
	cache.mu.Lock()
	cache.detachLocked()
	cache.mu.Unlock()
}

// FTSPostingsBuilds returns how many times full-text postings were built
// by a scan of their table.
func (c *Catalog) FTSPostingsBuilds() int64 {
	return c.ftsPostingsBuilds.Load()
}

// detachLocked stops recording and removes the tree observer. Callers
// hold mu.
func (cache *ftsPostingsCache) detachLocked() {
	cache.dmu.Lock()
	cache.recording = false
	cache.delta = nil
	cache.deltaN = 0
	cache.dmu.Unlock()
	if cache.tree != nil && cache.obsID != 0 {
		cache.tree.RemoveWriteObserver(cache.obsID)
	}
	cache.tree = nil
	cache.obsID = 0
	cache.ready = false
	cache.postings = nil
	cache.keys, cache.sortedN, cache.extra = nil, 0, nil
	cache.bytes = 0
}

// ftsPostingsView reads a cache's postings while its lock is held.
type ftsPostingsView struct{ cache *ftsPostingsCache }

// list is the sorted positions of the rows holding word (not to be kept
// or written).
func (v ftsPostingsView) list(word string) []uint32 { return v.cache.postings[word] }

// count is how many rows the postings list for word.
func (v ftsPostingsView) count(word string) int { return len(v.cache.postings[word]) }

// rowKeys turns sorted unique positions into sorted row keys.
func (v ftsPostingsView) rowKeys(pos []uint32) []string {
	out := make([]string, len(pos))
	appended := false
	for i, p := range pos {
		out[i] = v.cache.keys[p]
		appended = appended || int(p) >= v.cache.sortedN
	}
	if appended {
		sort.Strings(out)
	}
	return out
}

// observe records the words of a row the tree stored (or counts a delete).
// It runs on the writing goroutine after the tree write.
func (cache *ftsPostingsCache) observe(key string, value []byte, deleted bool) {
	cache.dmu.Lock()
	if !cache.recording {
		cache.dmu.Unlock()
		return
	}
	cache.churn++
	if deleted || cache.overflow {
		cache.dmu.Unlock()
		return
	}
	gen, cols, ncols, parser := cache.gen, cache.dcols, cache.dncols, cache.dparser
	cache.dmu.Unlock()

	row, live, err := decodeLiveRow(value, ncols)
	if err != nil {
		cache.dmu.Lock()
		if cache.gen == gen {
			// A row the postings cannot read: rebuild rather than miss it.
			cache.overflow = true
			cache.delta = nil
		}
		cache.dmu.Unlock()
		return
	}
	if !live {
		return
	}
	words := ftsRowWords(row, cols, parser)
	if len(words) == 0 {
		return
	}
	cache.dmu.Lock()
	defer cache.dmu.Unlock()
	if !cache.recording || cache.overflow || cache.gen != gen {
		return
	}
	if cache.delta == nil {
		cache.delta = make(map[string]*[]string)
	}
	key = strings.Clone(key)
	for _, w := range words {
		list := cache.delta[w]
		if list == nil {
			list = new([]string)
			cache.delta[strings.Clone(w)] = list
		}
		*list = append(*list, key)
	}
	cache.deltaN++
}

// ftsRowWords returns the distinct indexed words of row's columns cols.
func ftsRowWords(row []interface{}, cols []int, parser ftsParser) []string {
	var out []string
	var seen map[string]struct{}
	for _, ci := range cols {
		if ci >= len(row) || row[ci] == nil {
			continue
		}
		for _, w := range parser.words(ValueToStringKey(row[ci])) {
			if !parser.indexed(w) {
				continue
			}
			if seen == nil {
				seen = make(map[string]struct{}, 16)
			}
			if _, dup := seen[w]; dup {
				continue
			}
			seen[w] = struct{}{}
			out = append(out, w)
		}
	}
	return out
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

// withFTSPostings runs fn over idx's inverted postings (folded token ->
// sorted unique row keys, a superset of the rows the table holds) and the
// rows counted at their build, holding the cache's lock so a concurrent
// fold cannot change them; fn must not keep the map or its slices. The
// postings are built on first use and kept current by a tree observer
// (see ftsPostingsCache). It returns false, without calling fn, when no
// postings can serve: an MVCC read snapshot is bound, a commit is
// applying, the table is partitioned, foreign or not a btree, or the
// postings would pass ftsPostingsMaxBytes.
func (c *Catalog) withFTSPostings(idx *FTSIndexDef, table *TableDef, parser ftsParser, fn func(ftsPostingsView, int)) bool {
	if idx == nil || table == nil || table.Partition != nil || table.Type == "foreign" {
		return false
	}
	rawTree, exists := c.tableTrees[table.Name]
	if !exists || rawTree == nil {
		return false
	}
	tree, ok := rawTree.(*btree.BTree)
	if !ok || tree.HasBoundSnapshot() {
		return false
	}
	tblGuard := c.applyGuardFor(strings.ToLower(table.Name))
	globGuard := c.applyGuardFor("")
	if tblGuard.active.Load() != 0 || globGuard.active.Load() != 0 {
		return false
	}
	cols := make([]int, len(idx.Columns))
	for i, colName := range idx.Columns {
		ci := table.GetColumnIndex(colName)
		if ci < 0 || ci >= len(table.Columns) {
			return false
		}
		cols[i] = ci
	}
	ncols := len(table.Columns)
	cache := c.ftsPostingsCacheFor(idx.Name)

	// Fast path: current postings and nothing to fold, under the read lock.
	cache.mu.RLock()
	if cache.currentLocked(tree, cols, ncols, parser) && !cache.foldDue() {
		fn(ftsPostingsView{cache}, cache.docs)
		cache.mu.RUnlock()
		return true
	}
	cache.mu.RUnlock()

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if !cache.currentLocked(tree, cols, ncols, parser) || cache.rebuildDue() {
		if !cache.oversizeAt.IsZero() && time.Since(cache.oversizeAt) < ftsOversizeRetry &&
			cache.tree == tree {
			return false
		}
		if !c.buildFTSPostingsLocked(cache, tree, cols, ncols, parser) {
			return false
		}
	}
	if !cache.foldLocked() {
		return false
	}
	fn(ftsPostingsView{cache}, cache.docs)
	return true
}

// currentLocked reports whether the cache holds postings of tree built
// for these columns. Callers hold mu.
func (cache *ftsPostingsCache) currentLocked(tree *btree.BTree, cols []int, ncols int, parser ftsParser) bool {
	if !cache.ready || cache.tree != tree || cache.ncols != ncols || cache.parser != parser || len(cache.cols) != len(cols) {
		return false
	}
	for i := range cols {
		if cache.cols[i] != cols[i] {
			return false
		}
	}
	return true
}

// foldDue reports whether the observer recorded anything to fold or
// asked for a rebuild.
func (cache *ftsPostingsCache) foldDue() bool {
	cache.dmu.Lock()
	defer cache.dmu.Unlock()
	return cache.deltaN > 0 || cache.overflow || cache.churn > cache.docs+ftsChurnSlack
}

// rebuildDue reports whether the observer gave up on a row or the writes
// since the build passed the rows it counted.
func (cache *ftsPostingsCache) rebuildDue() bool {
	cache.dmu.Lock()
	defer cache.dmu.Unlock()
	return cache.overflow || cache.churn > cache.docs+ftsChurnSlack
}

// buildFTSPostingsLocked scans tree into new postings. The observer is
// recording before the scan starts, so a write the scan misses is in the
// delta folded afterwards. Callers hold mu.
func (c *Catalog) buildFTSPostingsLocked(cache *ftsPostingsCache, tree *btree.BTree, cols []int, ncols int, parser ftsParser) bool {
	if cache.tree != tree || cache.obsID == 0 {
		cache.detachLocked()
		cache.tree = tree
		cache.obsID = tree.AddWriteObserver(cache.observe)
	}
	cache.ready = false
	cache.postings = nil
	cache.keys, cache.sortedN, cache.extra = nil, 0, nil
	cache.bytes = 0
	cache.dmu.Lock()
	cache.gen++
	cache.recording = true
	cache.overflow = false
	cache.delta = nil
	cache.deltaN = 0
	cache.churn = 0
	cache.dcols = cols
	cache.dncols = ncols
	cache.dparser = parser
	cache.dmu.Unlock()

	maxBytes := ftsPostingsMaxBytes.Load()
	postings, keys, docCount, bytes, built := scanFTSPostings(tree, cols, ncols, parser, maxBytes)
	switch built {
	case ftsBuildFailed:
		cache.detachLocked()
		return false
	case ftsBuildOversize:
		cache.detachLocked()
		cache.oversizeAt = time.Now()
		cache.tree = tree // remembered so the retry wait applies to this tree
		return false
	}
	c.ftsPostingsBuilds.Add(1)
	cache.postings = postings
	cache.keys, cache.sortedN = keys, len(keys)
	cache.docs = docCount
	cache.bytes = bytes
	cache.cols = cols
	cache.ncols = ncols
	cache.parser = parser
	cache.oversizeAt = time.Time{}
	cache.ready = true
	return true
}

// foldLocked merges the observer's recorded words into the postings. It
// returns false when the observer gave up meanwhile or the postings pass
// ftsPostingsMaxBytes. Callers hold mu.
func (cache *ftsPostingsCache) foldLocked() bool {
	cache.dmu.Lock()
	delta, overflow := cache.delta, cache.overflow
	cache.delta = nil
	cache.deltaN = 0
	cache.dmu.Unlock()
	if overflow {
		// A row the observer could not read: the next MATCH rebuilds.
		return false
	}
	maxBytes := ftsPostingsMaxBytes.Load()
	for w, list := range delta {
		add := make([]uint32, len(*list))
		for i, key := range *list {
			add[i] = cache.positionLocked(key)
		}
		slices.Sort(add)
		add = slices.Compact(add)
		base, ok := cache.postings[w]
		if !ok {
			cache.bytes += int64(len(w)) + ftsWordBytes
		}
		merged := mergeSortedUniqueUint32(base, add)
		cache.bytes += int64(len(merged)-len(base)) * ftsEntryBytes
		cache.postings[w] = merged
	}
	if maxBytes > 0 && cache.bytes > maxBytes {
		tree := cache.tree
		cache.detachLocked()
		cache.oversizeAt = time.Now()
		cache.tree = tree
		return false
	}
	return true
}

// positionLocked is key's position in keys, appending it when new.
// Callers hold mu.
func (cache *ftsPostingsCache) positionLocked(key string) uint32 {
	sorted := cache.keys[:cache.sortedN]
	if i := sort.SearchStrings(sorted, key); i < len(sorted) && sorted[i] == key {
		return uint32(i)
	}
	if p, ok := cache.extra[key]; ok {
		return p
	}
	p := uint32(len(cache.keys))
	cache.keys = append(cache.keys, key)
	if cache.extra == nil {
		cache.extra = make(map[string]uint32)
	}
	cache.extra[key] = p
	cache.bytes += int64(len(key)) + ftsKeyBytes + ftsExtraBytes
	return p
}

// mergeSortedUniqueUint32 returns the sorted union of two sorted unique
// slices in a new slice (a is never written).
func mergeSortedUniqueUint32(a, b []uint32) []uint32 {
	if len(b) == 0 {
		return a
	}
	out := make([]uint32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		default:
			out = append(out, b[j])
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

// intersectSortedUint32 returns the intersection of two sorted unique slices.
func intersectSortedUint32(a, b []uint32) []uint32 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	out := make([]uint32, 0, len(a))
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

	var keys []string
	var served bool
	if !c.withFTSPostings(idx, table, parser, func(postings ftsPostingsView, docCount int) {
		keys, served = c.ftsCandidatesFrom(postings, docCount, m, pattern, parser)
	}) {
		return nil, false, nil
	}
	return keys, served, nil
}

// ftsCandidatesFrom turns a MATCH into candidate row keys from postings,
// or reports false when the search shape cannot be narrowed.
func (c *Catalog) ftsCandidatesFrom(postings ftsPostingsView, docCount int, m *query.MatchExpr, pattern string, parser ftsParser) ([]string, bool) {
	var candidates []uint32
	if !strings.HasPrefix(strings.ToUpper(m.Mode), "BOOLEAN") {
		// Natural language mode (and query expansion): row must contain at least
		// one indexed word from pattern.
		terms := ftsSearchTerms(pattern, m.Mode, parser)
		if len(terms) == 0 {
			c.ftsIndexPrunes.Add(1)
			return []string{}, true
		}
		for _, t := range terms {
			candidates = append(candidates, postings.list(t.word)...)
		}
		slices.Sort(candidates)
		candidates = slices.Compact(candidates)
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
						return []string{}, true
					}
				default:
					if !parser.indexed(t.word) {
						// Required unindexed word matches nothing in InnoDB.
						c.ftsIndexPrunes.Add(1)
						return []string{}, true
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
				return nil, false
			}
			// Intersect starting from the smallest posting list.
			sort.Slice(reqWords, func(i, j int) bool {
				return postings.count(reqWords[i]) < postings.count(reqWords[j])
			})
			cur := postings.list(reqWords[0])
			if len(cur) == 0 {
				c.ftsIndexPrunes.Add(1)
				return []string{}, true
			}
			cur = append([]uint32(nil), cur...)
			for _, w := range reqWords[1:] {
				cur = intersectSortedUint32(cur, postings.list(w))
				if len(cur) == 0 {
					c.ftsIndexPrunes.Add(1)
					return []string{}, true
				}
			}
			candidates = cur
		} else if allSimpleOptional {
			if len(optWords) == 0 {
				c.ftsIndexPrunes.Add(1)
				return []string{}, true
			}
			for _, w := range optWords {
				candidates = append(candidates, postings.list(w)...)
			}
			slices.Sort(candidates)
			candidates = slices.Compact(candidates)
		} else {
			return nil, false
		}
	}

	// If more than half the table matches (e.g. a very frequent token on a
	// non-trivial table), a sequential scan is cheaper than random lookups.
	if docCount >= 64 && len(candidates) > docCount/2 {
		return nil, false
	}
	c.ftsIndexPrunes.Add(1)
	return postings.rowKeys(candidates), true
}

type ftsBuildResult int

const (
	ftsBuilt ftsBuildResult = iota
	ftsBuildFailed
	ftsBuildOversize
)

// ftsBuildBatchRows is how many rows the scan hands a worker at a time.
const ftsBuildBatchRows = 512

// ftsBuildRow is a scanned row, copied out of the iterator's buffers.
type ftsBuildRow struct {
	key string
	val []byte
}

// ftsBuildPart is one worker's postings: rows are the row keys it read
// (with words), lists hold indexes into rows. Words map to positions in
// lists: assigning a map's string key again stores the new string, and
// words may alias the decoded value, so keys are clones.
type ftsBuildPart struct {
	wordAt map[string]int
	lists  [][]uint32
	rows   []string
	order  []uint32 // rows' indexes in key order
	global []uint32 // row index -> position in the merged keys
	docs   int
	bytes  int64
}

// scanFTSPostings reads tree once and splits its live rows' columns cols
// into words on up to eight workers (decoding and splitting rows was
// nearly all of a build), then merges their postings: the row keys in key
// order, and per word the sorted positions of its rows in them.
func scanFTSPostings(tree *btree.BTree, cols []int, ncols int, parser ftsParser, maxBytes int64) (map[string][]uint32, []string, int, int64, ftsBuildResult) {
	iter, err := scanUnordered(tree)
	if err != nil {
		return nil, nil, 0, 0, ftsBuildFailed
	}
	defer iter.Close()
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	var total atomic.Int64 // bytes so far, all workers
	var oversize atomic.Bool
	batches := make(chan []ftsBuildRow, workers)
	parts := make([]ftsBuildPart, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(part *ftsBuildPart) {
			defer wg.Done()
			part.wordAt = make(map[string]int)
			for batch := range batches {
				if oversize.Load() {
					continue // drain
				}
				var added int64
				for _, r := range batch {
					row, live, decErr := decodeLiveRow(r.val, ncols)
					if decErr != nil || !live {
						continue
					}
					part.docs++
					words := ftsRowWords(row, cols, parser)
					if len(words) == 0 {
						continue
					}
					ri := uint32(len(part.rows))
					part.rows = append(part.rows, r.key)
					added += int64(len(r.key)) + ftsKeyBytes
					for _, w := range words {
						i, ok := part.wordAt[w]
						if !ok {
							i = len(part.lists)
							part.wordAt[strings.Clone(w)] = i
							part.lists = append(part.lists, nil)
							added += int64(len(w)) + ftsWordBytes
						}
						part.lists[i] = append(part.lists[i], ri)
						added += ftsEntryBytes
					}
				}
				part.bytes += added
				if maxBytes > 0 && total.Add(added) > maxBytes {
					oversize.Store(true)
				}
			}
			// The rows in key order (a scan in key order leaves them
			// sorted already, which the sort finds in one pass).
			part.order = make([]uint32, len(part.rows))
			for i := range part.order {
				part.order[i] = uint32(i)
			}
			slices.SortFunc(part.order, func(a, b uint32) int { return strings.Compare(part.rows[a], part.rows[b]) })
		}(&parts[w])
	}
	failed := false
	batch := make([]ftsBuildRow, 0, ftsBuildBatchRows)
	for iter.HasNext() && !oversize.Load() {
		kBytes, valBytes, iterErr := iter.Next()
		if iterErr != nil {
			failed = true
			break
		}
		if kBytes == nil {
			break
		}
		batch = append(batch, ftsBuildRow{key: string(kBytes), val: append([]byte(nil), valBytes...)})
		if len(batch) == ftsBuildBatchRows {
			batches <- batch
			batch = make([]ftsBuildRow, 0, ftsBuildBatchRows)
		}
	}
	if len(batch) > 0 && !failed {
		batches <- batch
	}
	close(batches)
	wg.Wait()
	switch {
	case failed:
		return nil, nil, 0, 0, ftsBuildFailed
	case oversize.Load():
		return nil, nil, 0, 0, ftsBuildOversize
	}
	nrows := 0
	docCount := 0
	var bytes int64
	for p := range parts {
		nrows += len(parts[p].rows)
		docCount += parts[p].docs
		bytes += parts[p].bytes
		parts[p].global = make([]uint32, len(parts[p].rows))
	}
	if uint64(nrows) >= 1<<32 {
		return nil, nil, 0, 0, ftsBuildOversize
	}
	// Merge the parts' sorted rows into keys (each row key is read once,
	// so no two parts hold one).
	keys := make([]string, 0, nrows)
	heads := make([]int, len(parts))
	for len(keys) < nrows {
		best := -1
		for p := range parts {
			if heads[p] == len(parts[p].order) {
				continue
			}
			if best < 0 || parts[p].rows[parts[p].order[heads[p]]] < parts[best].rows[parts[best].order[heads[best]]] {
				best = p
			}
		}
		part := &parts[best]
		ri := part.order[heads[best]]
		part.global[ri] = uint32(len(keys))
		keys = append(keys, part.rows[ri])
		heads[best]++
	}
	merged := make(map[string][]uint32)
	for p := range parts {
		part := &parts[p]
		for w, i := range part.wordAt {
			list := part.lists[i]
			for k, ri := range list {
				list[k] = part.global[ri]
			}
			if prev, ok := merged[w]; ok {
				merged[w] = append(prev, list...)
				bytes -= int64(len(w)) + ftsWordBytes // counted by each part
				continue
			}
			merged[w] = list
		}
		part.rows, part.order, part.global, part.lists = nil, nil, nil, nil
	}
	if maxBytes > 0 && bytes > maxBytes {
		return nil, nil, 0, 0, ftsBuildOversize
	}
	// Sort the lists on the workers too: sorting every list was a third
	// of a build.
	lists := make(chan []uint32, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for list := range lists {
				slices.Sort(list)
			}
		}()
	}
	for _, list := range merged {
		lists <- list
	}
	close(lists)
	wg.Wait()
	return merged, keys, docCount, bytes, ftsBuilt
}
