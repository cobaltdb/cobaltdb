// Package optimizer provides query optimization for CobaltDB
package optimizer

import (
	"sort"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Config holds optimizer configuration
type Config struct {
	Enabled                 bool
	EnableIndexSelection    bool
	EnableJoinReorder       bool
	EnablePredicatePushdown bool
	MaxJoinReorderTables    int
}

// DefaultConfig returns default optimizer configuration
func DefaultConfig() *Config {
	return &Config{
		Enabled:                 true,
		EnableIndexSelection:    true,
		EnableJoinReorder:       true,
		EnablePredicatePushdown: true,
		MaxJoinReorderTables:    6,
	}
}

// Statistics holds table statistics for optimization
type Statistics struct {
	TableStats map[string]*TableStatistics
}

// TableStatistics holds statistics for a table
type TableStatistics struct {
	TableName    string
	RowCount     int64
	ColumnStats  map[string]*ColumnStatistics
	IndexStats   map[string]*IndexStatistics
	LastAnalyzed int64
}

// ColumnStatistics holds statistics for a column
type ColumnStatistics struct {
	ColumnName     string
	DistinctValues int64
	NullCount      int64
}

// IndexStatistics holds statistics for an index
type IndexStatistics struct {
	IndexName   string
	TableName   string
	Columns     []string
	IsUnique    bool
	Selectivity float64
}

// Optimizer optimizes SQL queries
type Optimizer struct {
	config *Config
	stats  *Statistics
	// mu guards stats. The engine shares one Optimizer across goroutines:
	// EXPLAIN reads statistics from query handlers (explain.go) while
	// UpdateTableStatistics replaces them from other callers.
	mu sync.RWMutex
}

// New creates a new query optimizer
func New(config *Config, stats *Statistics) *Optimizer {
	if config == nil {
		config = DefaultConfig()
	} else {
		config = cloneConfig(config)
	}
	if stats == nil {
		stats = &Statistics{TableStats: make(map[string]*TableStatistics)}
	} else {
		stats = cloneStatistics(stats)
	}
	return &Optimizer{config: config, stats: stats}
}

// Optimize optimizes a SELECT statement.
// The caller's statement is never mutated: when a rewrite applies, the
// statement is deep-copied first and the copy is returned. This matters
// because parsed statements are shared (e.g. via the query plan cache) and
// must remain immutable after parse.
func (o *Optimizer) Optimize(stmt *query.SelectStmt) (*query.SelectStmt, error) {
	if !o.config.Enabled || stmt == nil {
		return stmt, nil
	}

	if !o.config.EnableJoinReorder || len(stmt.Joins) < 2 || len(stmt.Joins) > o.config.MaxJoinReorderTables {
		return stmt, nil
	}
	if !hasReorderableInnerJoinRun(stmt.Joins) {
		return stmt, nil
	}

	cloned := query.CloneStatement(stmt).(*query.SelectStmt)
	return o.reorderJoins(cloned), nil
}

func isReorderableInnerJoin(j *query.JoinClause) bool {
	return j != nil && !j.Natural &&
		(j.Type == query.TokenInner || j.Type == query.TokenJoin)
}

func hasReorderableInnerJoinRun(joins []*query.JoinClause) bool {
	runLen := 0
	for _, j := range joins {
		if isReorderableInnerJoin(j) {
			runLen++
			if runLen >= 2 {
				return true
			}
		} else {
			runLen = 0
		}
	}
	return false
}

// reorderJoins reorders JOINs for optimal performance.
//
// Only runs of CONSECUTIVE INNER joins are reordered: INNER joins commute
// with each other, but moving a join across a LEFT/RIGHT/CROSS (outer) join
// changes which rows are preserved/eliminated and therefore changes query
// results. Each maximal run of inner joins is sorted independently; outer
// joins keep their positions.
func (o *Optimizer) reorderJoins(stmt *query.SelectStmt) *query.SelectStmt {
	if len(stmt.Joins) < 2 || len(stmt.Joins) > o.config.MaxJoinReorderTables {
		return stmt
	}

	ordered := make([]*query.JoinClause, len(stmt.Joins))
	copy(ordered, stmt.Joins)

	// Precompute selectivity for every join under a single RLock acquisition
	// rather than locking inside every comparator call of sort.SliceStable.
	selectivities := make([]float64, len(ordered))
	o.mu.RLock()
	for i, j := range ordered {
		selectivities[i] = o.estimateJoinSelectivityLocked(j)
	}
	o.mu.RUnlock()

	type indexedJoin struct {
		join *query.JoinClause
		sel  float64
	}

	// Sort each maximal run of consecutive INNER joins by estimated
	// selectivity (most selective first).
	for start := 0; start < len(ordered); {
		if !isReorderableInnerJoin(ordered[start]) {
			start++
			continue
		}
		end := start
		for end < len(ordered) && isReorderableInnerJoin(ordered[end]) {
			end++
		}
		if end-start >= 2 {
			run := make([]indexedJoin, end-start)
			for i := start; i < end; i++ {
				run[i-start] = indexedJoin{join: ordered[i], sel: selectivities[i]}
			}
			sort.SliceStable(run, func(i, j int) bool {
				return run[i].sel < run[j].sel
			})
			for i, item := range run {
				ordered[start+i] = item.join
			}
		}
		start = end
	}

	// An ON clause must not move before a table it references. Preserve the
	// original order when dependencies cannot be resolved conservatively.
	if !joinDependenciesAvailable(stmt.From, ordered) {
		return stmt
	}
	stmt.Joins = ordered
	return stmt
}

func joinDependenciesAvailable(from *query.TableRef, joins []*query.JoinClause) bool {
	available := make(map[string]bool)
	addTable := func(table *query.TableRef) {
		if table != nil {
			name := table.Name
			if table.Alias != "" {
				name = table.Alias
			}
			available[strings.ToLower(name)] = true
		}
	}
	addTable(from)
	var valid func(query.Expression) bool
	valid = func(expr query.Expression) bool {
		switch e := expr.(type) {
		case nil, *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral, *query.NullLiteral, *query.PlaceholderExpr:
			return true
		case *query.QualifiedIdentifier:
			return available[strings.ToLower(e.Table)]
		case *query.ColumnRef:
			return e.Table != "" && available[strings.ToLower(e.Table)]
		case *query.BinaryExpr:
			return valid(e.Left) && valid(e.Right)
		case *query.UnaryExpr:
			return valid(e.Expr)
		case *query.IsNullExpr:
			return valid(e.Expr)
		case *query.CastExpr:
			return valid(e.Expr)
		case *query.BetweenExpr:
			return valid(e.Expr) && valid(e.Lower) && valid(e.Upper)
		case *query.LikeExpr:
			return valid(e.Expr) && valid(e.Pattern) && valid(e.Escape)
		default:
			return false
		}
	}
	for _, join := range joins {
		if join == nil {
			continue
		}
		addTable(join.Table)
		if !valid(join.Condition) {
			return false
		}
	}
	return true
}

func (o *Optimizer) estimateJoinSelectivityLocked(join *query.JoinClause) float64 {
	selectivity := 0.3

	if join == nil || join.Table == nil {
		return selectivity
	}

	stats := o.stats.TableStats[join.Table.Name]
	if stats == nil {
		return selectivity
	}

	switch join.Type {
	case query.TokenInner:
		selectivity = 0.1
	case query.TokenLeft, query.TokenRight:
		selectivity = 0.5
	case query.TokenCross:
		selectivity = 1.0
	}

	if stats.RowCount > 10000 {
		selectivity *= 0.8
	}

	return selectivity
}

// SelectBestIndex selects the best index for a table
func (o *Optimizer) SelectBestIndex(tableName string, where query.Expression) string {
	if !o.config.EnableIndexSelection {
		return ""
	}

	// Stats entries are immutable snapshots; reading the fetched entry
	// outside the lock is safe.
	o.mu.RLock()
	stats := o.stats.TableStats[tableName]
	o.mu.RUnlock()
	if stats == nil || len(stats.IndexStats) == 0 {
		return ""
	}

	columns := o.extractColumnReferences(where)
	if len(columns) == 0 {
		return ""
	}

	bestIndex := ""
	bestScore := 0.0

	for indexName, indexStats := range stats.IndexStats {
		score := o.scoreIndex(columns, indexStats)
		if score > bestScore {
			bestScore = score
			bestIndex = indexName
		}
	}

	return bestIndex
}

// extractColumnReferences extracts column names from an expression.
// It mirrors the coverage of extractColumnsRecursive in advisor.go:
// - Identifiers and qualified identifiers
// - Binary/unary operators
// - Function arguments, CASE results, subquery columns
//
// If you add a case here, check whether advisor.go also needs the same case.
func (o *Optimizer) extractColumnReferences(expr query.Expression) []string {
	columns := make([]string, 0)

	var traverse func(query.Expression)
	traverse = func(e query.Expression) {
		if e == nil {
			return
		}
		switch v := e.(type) {
		case *query.Identifier:
			columns = append(columns, v.Name)
		case *query.ColumnRef:
			columns = append(columns, v.Column)
		case *query.RowExpr:
			for _, item := range v.Items {
				traverse(item)
			}
		case *query.QualifiedIdentifier:
			columns = append(columns, v.Column)
		case *query.BinaryExpr:
			traverse(v.Left)
			traverse(v.Right)
		case *query.UnaryExpr:
			traverse(v.Expr)
		case *query.InExpr:
			traverse(v.Expr)
			for _, item := range v.List {
				traverse(item)
			}
			if v.Subquery != nil && v.Subquery.Where != nil {
				traverse(v.Subquery.Where)
			}
		case *query.LikeExpr:
			traverse(v.Expr)
			traverse(v.Pattern)
		case *query.IsNullExpr:
			traverse(v.Expr)
		case *query.FunctionCall:
			for _, arg := range v.Args {
				traverse(arg)
			}
		case *query.BetweenExpr:
			traverse(v.Expr)
			traverse(v.Lower)
			traverse(v.Upper)
		case *query.CastExpr:
			traverse(v.Expr)
		case *query.CaseExpr:
			traverse(v.Expr)
			for _, w := range v.Whens {
				traverse(w.Condition)
				traverse(w.Result)
			}
			traverse(v.Else)
		case *query.ExistsExpr:
			if v.Subquery != nil && v.Subquery.Where != nil {
				traverse(v.Subquery.Where)
			}
		}
	}

	traverse(expr)
	return columns
}

// scoreIndex scores how well an index matches the query columns
func (o *Optimizer) scoreIndex(columns []string, indexStats *IndexStatistics) float64 {
	if len(indexStats.Columns) == 0 {
		return 0.0
	}

	score := 0.0
	matchedColumns := 0

	for i, indexCol := range indexStats.Columns {
		found := false
		for _, col := range columns {
			if strings.EqualFold(indexCol, col) {
				found = true
				break
			}
		}
		if found {
			matchedColumns++
			score += float64(len(indexStats.Columns)-i) * 10.0
		} else {
			break
		}
	}

	if indexStats.IsUnique && matchedColumns == len(indexStats.Columns) {
		score *= 2.0
	}

	score *= (1.0 + indexStats.Selectivity)
	return score
}

// UpdateStatistics updates statistics for a table
func (o *Optimizer) UpdateStatistics(tableName string, stats *TableStatistics) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.stats.TableStats == nil {
		o.stats.TableStats = make(map[string]*TableStatistics)
	}
	o.stats.TableStats[tableName] = cloneTableStatistics(stats)
}

// GetTableStatistics returns statistics for a table
func (o *Optimizer) GetTableStatistics(tableName string) *TableStatistics {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return cloneTableStatistics(o.stats.TableStats[tableName])
}

func cloneConfig(config *Config) *Config {
	if config == nil {
		return nil
	}
	cloned := *config
	return &cloned
}

func cloneStatistics(stats *Statistics) *Statistics {
	if stats == nil {
		return nil
	}
	cloned := &Statistics{TableStats: make(map[string]*TableStatistics, len(stats.TableStats))}
	for tableName, tableStats := range stats.TableStats {
		cloned.TableStats[tableName] = cloneTableStatistics(tableStats)
	}
	return cloned
}

func cloneTableStatistics(stats *TableStatistics) *TableStatistics {
	if stats == nil {
		return nil
	}
	cloned := *stats
	cloned.ColumnStats = make(map[string]*ColumnStatistics, len(stats.ColumnStats))
	for columnName, columnStats := range stats.ColumnStats {
		if columnStats == nil {
			continue
		}
		copied := *columnStats
		cloned.ColumnStats[columnName] = &copied
	}
	cloned.IndexStats = make(map[string]*IndexStatistics, len(stats.IndexStats))
	for indexName, indexStats := range stats.IndexStats {
		if indexStats == nil {
			continue
		}
		copied := *indexStats
		if indexStats.Columns != nil {
			copied.Columns = make([]string, len(indexStats.Columns))
			copy(copied.Columns, indexStats.Columns)
		}
		cloned.IndexStats[indexName] = &copied
	}
	return &cloned
}
