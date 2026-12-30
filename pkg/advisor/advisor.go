package advisor

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ColumnPattern tracks how a single column is used in queries.
type ColumnPattern struct {
	ColumnName   string
	SelectCount  int64
	WhereCount   int64
	JoinCount    int64
	OrderByCount int64
	GroupByCount int64
}

// TablePattern aggregates column usage for one table.
type TablePattern struct {
	TableName string
	Columns   map[string]*ColumnPattern
}

// IndexRecommendation represents a suggested index.
type IndexRecommendation struct {
	TableName  string
	Columns    []string
	Reason     string
	QueryCount int64
	Priority   float64
	Existing   bool
}

// IndexAdvisor analyzes executed queries and recommends missing indexes.
type IndexAdvisor struct {
	patterns    map[string]*TablePattern // tableName -> pattern
	mu          sync.RWMutex
	maxPatterns int
}

// NewIndexAdvisor creates a new advisor.
func NewIndexAdvisor() *IndexAdvisor {
	return &IndexAdvisor{
		patterns:    make(map[string]*TablePattern),
		maxPatterns: 10000,
	}
}

// Analyze inspects a SQL statement and records column usage patterns.
// AST inspection runs completely lock-free; steady-state counter increments
// use RLock + atomic.AddInt64, acquiring the exclusive lock only on the first
// sighting of a (table, column) pair.
func (a *IndexAdvisor) Analyze(stmt query.Statement) {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		a.analyzeSelect(s)
	case *query.UpdateStmt:
		a.analyzeUpdate(s)
	case *query.DeleteStmt:
		a.analyzeDelete(s)
	}
}

func (a *IndexAdvisor) recordAndInc(tableName, columnName string, inc func(*ColumnPattern)) {
	if tableName == "" || columnName == "" {
		return
	}
	// Fast path: table and column already exist — shared RLock + atomic increment.
	a.mu.RLock()
	if tp, ok := a.patterns[tableName]; ok {
		if cp, ok := tp.Columns[columnName]; ok {
			inc(cp)
			a.mu.RUnlock()
			return
		}
	}
	a.mu.RUnlock()

	// Slow path: allocate new table/column pattern under write lock.
	a.mu.Lock()
	if cp := a.recordLocked(tableName, columnName); cp != nil {
		inc(cp)
	}
	a.mu.Unlock()
}

func (a *IndexAdvisor) analyzeSelect(stmt *query.SelectStmt) {
	primaryTable := ""
	if stmt.From != nil {
		primaryTable = stmt.From.Name
	}
	aliases := make(map[string]string)
	addAlias := func(table *query.TableRef) {
		if table != nil && table.Alias != "" {
			aliases[strings.ToLower(table.Alias)] = table.Name
		}
	}
	addAlias(stmt.From)
	for _, join := range stmt.Joins {
		addAlias(join.Table)
	}

	// Helper to record columns, mapping unqualified identifiers to primary table.
	recordCols := func(cols map[string][]string, counter func(*ColumnPattern)) {
		for tableName, colNames := range cols {
			if tableName == "" && primaryTable != "" {
				tableName = primaryTable
			} else if name, ok := aliases[strings.ToLower(tableName)]; ok {
				tableName = name
			}
			for _, col := range colNames {
				if tableName != "" {
					a.recordAndInc(tableName, col, counter)
				}
			}
		}
	}

	if stmt.Where != nil {
		recordCols(extractColumns(stmt.Where), func(cp *ColumnPattern) { atomic.AddInt64(&cp.WhereCount, 1) })
	}
	for _, join := range stmt.Joins {
		if join.Condition != nil {
			recordCols(extractColumns(join.Condition), func(cp *ColumnPattern) { atomic.AddInt64(&cp.JoinCount, 1) })
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob.Expr != nil {
			recordCols(extractColumns(ob.Expr), func(cp *ColumnPattern) { atomic.AddInt64(&cp.OrderByCount, 1) })
		}
	}
	for _, gb := range stmt.GroupBy {
		recordCols(extractColumns(gb), func(cp *ColumnPattern) { atomic.AddInt64(&cp.GroupByCount, 1) })
	}
}

func (a *IndexAdvisor) recordDMLWhere(table, alias string, sources []*query.TableRef, where query.Expression) {
	aliases := map[string]string{}
	if alias != "" {
		aliases[strings.ToLower(alias)] = table
	}
	for _, source := range sources {
		if source != nil && source.Alias != "" {
			aliases[strings.ToLower(source.Alias)] = source.Name
		}
	}
	for owner, columns := range extractColumns(where) {
		if owner == "" {
			owner = table
		} else if name, ok := aliases[strings.ToLower(owner)]; ok {
			owner = name
		}
		for _, column := range columns {
			a.recordAndInc(owner, column, func(cp *ColumnPattern) { atomic.AddInt64(&cp.WhereCount, 1) })
		}
	}
}

func (a *IndexAdvisor) analyzeUpdate(stmt *query.UpdateStmt) {
	sources := []*query.TableRef{stmt.From}
	for _, join := range stmt.Joins {
		if join != nil {
			sources = append(sources, join.Table)
		}
	}
	a.recordDMLWhere(stmt.Table, stmt.Alias, sources, stmt.Where)
	for _, set := range stmt.Set {
		if set != nil {
			a.recordAndInc(stmt.Table, set.Column, func(cp *ColumnPattern) { atomic.AddInt64(&cp.SelectCount, 1) })
		}
	}
}

func (a *IndexAdvisor) analyzeDelete(stmt *query.DeleteStmt) {
	a.recordDMLWhere(stmt.Table, stmt.Alias, stmt.Using, stmt.Where)
}

func (a *IndexAdvisor) recordLocked(tableName, columnName string) *ColumnPattern {
	tp, ok := a.patterns[tableName]
	if !ok {
		if len(a.patterns) >= a.maxPatterns {
			return nil
		}
		tp = &TablePattern{
			TableName: tableName,
			Columns:   make(map[string]*ColumnPattern),
		}
		a.patterns[tableName] = tp
	}
	cp, ok := tp.Columns[columnName]
	if !ok {
		cp = &ColumnPattern{ColumnName: columnName}
		tp.Columns[columnName] = cp
	}
	return cp
}

// Recommendations returns missing index suggestions based on observed query patterns.
// existingIndexes maps tableName -> list of existing index column lists.
func (a *IndexAdvisor) Recommendations(existingIndexes map[string][][]string) []*IndexRecommendation {
	a.mu.RLock()
	defer a.mu.RUnlock()

	var recs []*IndexRecommendation
	for tableName, tp := range a.patterns {
		existingCols := existingIndexes[tableName]

		// Snapshot atomic counts under RLock for consistent scoring.
		var columns []*ColumnPattern
		for _, cp := range tp.Columns {
			snap := &ColumnPattern{
				ColumnName:   cp.ColumnName,
				SelectCount:  atomic.LoadInt64(&cp.SelectCount),
				WhereCount:   atomic.LoadInt64(&cp.WhereCount),
				JoinCount:    atomic.LoadInt64(&cp.JoinCount),
				OrderByCount: atomic.LoadInt64(&cp.OrderByCount),
				GroupByCount: atomic.LoadInt64(&cp.GroupByCount),
			}
			columns = append(columns, snap)
		}
		sort.Slice(columns, func(i, j int) bool {
			scoreI := columns[i].WhereCount*10 + columns[i].JoinCount*8 + columns[i].OrderByCount*4 + columns[i].GroupByCount*2
			scoreJ := columns[j].WhereCount*10 + columns[j].JoinCount*8 + columns[j].OrderByCount*4 + columns[j].GroupByCount*2
			return scoreI > scoreJ
		})

		// Single-column recommendations
		for _, cp := range columns {
			cols := []string{cp.ColumnName}
			if a.hasExactIndex(existingCols, cols) || a.isPrefixOfExisting(existingCols, cols) || a.columnInExisting(existingCols, cp.ColumnName) {
				continue
			}
			score := float64(cp.WhereCount*10 + cp.JoinCount*8 + cp.OrderByCount*4 + cp.GroupByCount*2)
			if score <= 0 {
				continue
			}
			reason := a.buildReason(cp)
			recs = append(recs, &IndexRecommendation{
				TableName:  tableName,
				Columns:    cols,
				Reason:     reason,
				QueryCount: cp.WhereCount + cp.JoinCount + cp.OrderByCount + cp.GroupByCount,
				Priority:   score,
			})
		}

		// Multi-column composite recommendations (top 2-3 columns)
		if len(columns) >= 2 {
			var topCols []string
			var topScore int64
			for i := 0; i < len(columns) && i < 3; i++ {
				if columns[i].WhereCount+columns[i].JoinCount > 0 {
					topCols = append(topCols, columns[i].ColumnName)
					topScore += columns[i].WhereCount*10 + columns[i].JoinCount*8
				}
			}
			if len(topCols) >= 2 && !a.hasExactIndex(existingCols, topCols) && !a.isPrefixOfExisting(existingCols, topCols) {
				recs = append(recs, &IndexRecommendation{
					TableName:  tableName,
					Columns:    append([]string(nil), topCols...),
					Reason:     fmt.Sprintf("composite index for frequent WHERE/JOIN on (%s)", strings.Join(topCols, ", ")),
					QueryCount: topScore / 10,
					Priority:   float64(topScore) * 1.2, // slightly boost composite
				})
			}
		}
	}

	// Sort by priority descending
	sort.Slice(recs, func(i, j int) bool {
		return recs[i].Priority > recs[j].Priority
	})

	return recs
}

// Snapshot returns a read-only copy of all recorded patterns.
func (a *IndexAdvisor) Snapshot() map[string]*TablePattern {
	a.mu.RLock()
	defer a.mu.RUnlock()

	out := make(map[string]*TablePattern, len(a.patterns))
	for tn, tp := range a.patterns {
		copyTp := &TablePattern{
			TableName: tp.TableName,
			Columns:   make(map[string]*ColumnPattern, len(tp.Columns)),
		}
		for cn, cp := range tp.Columns {
			copyCp := ColumnPattern{
				ColumnName:   cp.ColumnName,
				SelectCount:  atomic.LoadInt64(&cp.SelectCount),
				WhereCount:   atomic.LoadInt64(&cp.WhereCount),
				JoinCount:    atomic.LoadInt64(&cp.JoinCount),
				OrderByCount: atomic.LoadInt64(&cp.OrderByCount),
				GroupByCount: atomic.LoadInt64(&cp.GroupByCount),
			}
			copyTp.Columns[cn] = &copyCp
		}
		out[tn] = copyTp
	}
	return out
}

// Reset clears all recorded patterns.
func (a *IndexAdvisor) Reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.patterns = make(map[string]*TablePattern)
}

func (a *IndexAdvisor) hasExactIndex(existing [][]string, cols []string) bool {
	for _, idx := range existing {
		if len(idx) == len(cols) && slices.EqualFunc(idx, cols, strings.EqualFold) {
			return true
		}
	}
	return false
}

func (a *IndexAdvisor) columnInExisting(existing [][]string, col string) bool {
	for _, idx := range existing {
		for _, c := range idx {
			if strings.EqualFold(c, col) {
				return true
			}
		}
	}
	return false
}

func (a *IndexAdvisor) isPrefixOfExisting(existing [][]string, cols []string) bool {
	for _, idx := range existing {
		if len(idx) >= len(cols) {
			match := true
			for i := range cols {
				if !strings.EqualFold(idx[i], cols[i]) {
					match = false
					break
				}
			}
			if match {
				return true
			}
		}
	}
	return false
}

func (a *IndexAdvisor) buildReason(cp *ColumnPattern) string {
	var parts []string
	if cp.WhereCount > 0 {
		parts = append(parts, fmt.Sprintf("WHERE (x%d)", cp.WhereCount))
	}
	if cp.JoinCount > 0 {
		parts = append(parts, fmt.Sprintf("JOIN (x%d)", cp.JoinCount))
	}
	if cp.OrderByCount > 0 {
		parts = append(parts, fmt.Sprintf("ORDER BY (x%d)", cp.OrderByCount))
	}
	if cp.GroupByCount > 0 {
		parts = append(parts, fmt.Sprintf("GROUP BY (x%d)", cp.GroupByCount))
	}
	return fmt.Sprintf("frequent %s usage", strings.Join(parts, ", "))
}

// extractColumns walks an expression and returns a map of tableName -> columnNames.
// For unqualified identifiers, tableName is "".
func extractColumns(expr query.Expression) map[string][]string {
	result := make(map[string][]string)
	extractColumnsRecursive(expr, result)
	return result
}

func extractColumnsRecursive(expr query.Expression, out map[string][]string) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case *query.Identifier:
		out[""] = appendIfMissing(out[""], e.Name)
	case *query.QualifiedIdentifier:
		out[e.Table] = appendIfMissing(out[e.Table], e.Column)
	case *query.BinaryExpr:
		extractColumnsRecursive(e.Left, out)
		extractColumnsRecursive(e.Right, out)
	case *query.UnaryExpr:
		extractColumnsRecursive(e.Expr, out)
	case *query.InExpr:
		extractColumnsRecursive(e.Expr, out)
		for _, item := range e.List {
			extractColumnsRecursive(item, out)
		}
		if e.Subquery != nil {
			mergeQualifiedColumns(out, extractColumns(e.Subquery.Where))
		}
	case *query.LikeExpr:
		extractColumnsRecursive(e.Expr, out)
		extractColumnsRecursive(e.Pattern, out)
	case *query.IsNullExpr:
		extractColumnsRecursive(e.Expr, out)
	case *query.FunctionCall:
		for _, arg := range e.Args {
			extractColumnsRecursive(arg, out)
		}
	case *query.BetweenExpr:
		extractColumnsRecursive(e.Expr, out)
		extractColumnsRecursive(e.Lower, out)
		extractColumnsRecursive(e.Upper, out)
	case *query.CastExpr:
		extractColumnsRecursive(e.Expr, out)
	case *query.CaseExpr:
		extractColumnsRecursive(e.Expr, out)
		for _, w := range e.Whens {
			extractColumnsRecursive(w.Condition, out)
			extractColumnsRecursive(w.Result, out)
		}
		extractColumnsRecursive(e.Else, out)
	case *query.ExistsExpr:
		if e.Subquery != nil {
			mergeQualifiedColumns(out, extractColumns(e.Subquery.Where))
		}
	}
}

// mergeQualifiedColumns merges src into dst, skipping unqualified ("" table)
// entries: unqualified columns inside a subquery belong to the subquery's own
// FROM tables, which are unknown here — attributing them to the outer query's
// primary table would recommend indexes on columns that table does not have.
func mergeQualifiedColumns(dst, src map[string][]string) {
	for t, cols := range src {
		if t == "" {
			continue
		}
		for _, col := range cols {
			dst[t] = appendIfMissing(dst[t], col)
		}
	}
}

func appendIfMissing(slice []string, item string) []string {
	for _, s := range slice {
		if strings.EqualFold(s, item) {
			return slice
		}
	}
	return append(slice, item)
}
