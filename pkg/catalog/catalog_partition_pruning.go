package catalog

import (
	"math"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/fdw"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// PartitionPrunes returns the total number of queries/scans where partition
// pruning eliminated at least one partition from scanning.
func (c *Catalog) PartitionPrunes() int64 {
	return c.partitionPrunes.Load()
}

// getPartitionTreesAndNames returns aligned (trees, treeNames) for table under
// where, pruning provably irrelevant partitions for partitioned tables.
func (c *Catalog) getPartitionTreesAndNames(table *TableDef, alias string, where query.Expression, args []interface{}) ([]btree.TreeStore, []string, error) {
	if table == nil || table.Partition == nil {
		trees, err := c.getTableTreesForScan(table)
		if err != nil {
			return nil, nil, err
		}
		return trees, []string{table.Name}, nil
	}
	prunedNames, _, pruned := c.prunePartitionTreeNames(table, alias, where, args)
	if pruned {
		c.partitionPrunes.Add(1)
	}
	trees := make([]btree.TreeStore, 0, len(prunedNames))
	names := make([]string, 0, len(prunedNames))
	for _, name := range prunedNames {
		if tree, exists := c.tableTrees[name]; exists {
			trees = append(trees, c.tableTreeForRead(name, tree))
			names = append(names, name)
		}
	}
	return trees, names, nil
}

// getTableTreesForPartitionWhere is getTableTreesForWhere with empty FDW scan options.
func (c *Catalog) getTableTreesForPartitionWhere(table *TableDef, alias string, where query.Expression, args []interface{}) ([]btree.TreeStore, error) {
	return c.getTableTreesForWhere(table, alias, where, args, fdw.ScanOptions{})
}

// getTableTreesForWhere returns the B-trees to scan for table under where.
// For non-partitioned or foreign tables it delegates to
// getTableTreesForScanWithOptions. For partitioned tables it prunes provably
// irrelevant partitions based on WHERE predicates on the partitioning column.
func (c *Catalog) getTableTreesForWhere(table *TableDef, alias string, where query.Expression, args []interface{}, scanOptions fdw.ScanOptions) ([]btree.TreeStore, error) {
	if table == nil || table.Partition == nil || table.Type == "foreign" {
		return c.getTableTreesForScanWithOptions(table, scanOptions)
	}
	treeNames, _, pruned := c.prunePartitionTreeNames(table, alias, where, args)
	if pruned {
		c.partitionPrunes.Add(1)
	}
	trees := make([]btree.TreeStore, 0, len(treeNames))
	for _, name := range treeNames {
		if tree, exists := c.tableTrees[name]; exists {
			trees = append(trees, c.tableTreeForRead(name, tree))
		}
	}
	return trees, nil
}

// prunePartitionTreeNames determines which partitions of table may hold rows
// matching where. It returns:
//   - treeNames: surviving "table:partition" tree names
//   - partNames: surviving partition names (for EXPLAIN partitions column)
//   - pruned: true iff at least one partition was eliminated
//
// When pruning cannot prove a partition is irrelevant (e.g. expression-based
// partitioning, non-constant predicate, unknown placeholder, or incompatible
// collation/type), all partitions are conservatively returned.
func (c *Catalog) prunePartitionTreeNames(table *TableDef, alias string, where query.Expression, args []interface{}) (treeNames []string, partNames []string, pruned bool) {
	if table == nil || table.Partition == nil {
		return nil, nil, false
	}
	parts := table.Partition.Partitions
	if len(parts) == 0 {
		return nil, []string{}, false
	}
	allResult := func() ([]string, []string, bool) {
		tn := make([]string, len(parts))
		pn := make([]string, len(parts))
		for i, p := range parts {
			tn[i] = table.Name + ":" + p.Name
			pn[i] = p.Name
		}
		return tn, pn, false
	}

	if where == nil {
		return allResult()
	}
	if table.partitionTupleColumns() != nil {
		// Several columns: RANGE COLUMNS by its first column, LIST COLUMNS
		// and KEY by routing the tuples the WHERE leaves them.
		var keep []bool
		var ok bool
		if table.Partition.Type == query.PartitionTypeRange {
			keep, ok = c.pruneRangeColumnsPrefix(table, alias, where, args)
		} else {
			keep, ok = c.prunePartitionTuples(table, alias, where, args)
		}
		if !ok {
			return allResult()
		}
		treeNames, partNames = make([]string, 0, len(parts)), make([]string, 0, len(parts))
		for i, p := range parts {
			if keep[i] {
				treeNames = append(treeNames, table.Name+":"+p.Name)
				partNames = append(partNames, p.Name)
			}
		}
		return treeNames, partNames, len(treeNames) < len(parts)
	}

	// Support monotonic expression-based RANGE partitioning:
	// RANGE (YEAR(col)), RANGE (TO_DAYS(col)), RANGE (UNIX_TIMESTAMP(col)).
	if table.Partition.Expr != "" {
		keep, ok := pruneMonotonicExprPartitions(table, alias, where, args)
		keep, ok = andPartitionMasks(keep, ok)(c.prunePartitionsByPoints(table, alias, where, args))
		if ok {
			treeNames = make([]string, 0, len(parts))
			partNames = make([]string, 0, len(parts))
			for i, p := range parts {
				if keep[i] {
					treeNames = append(treeNames, table.Name+":"+p.Name)
					partNames = append(partNames, p.Name)
				}
			}
			return treeNames, partNames, len(treeNames) < len(parts)
		}
		return allResult()
	}
	partCol := table.Partition.Column
	if partCol == "" && table.Partition.Type == query.PartitionTypeKey && len(table.PrimaryKey) > 0 {
		partCol = table.PrimaryKey[0]
	}
	if partCol == "" {
		return allResult()
	}

	keep, ok := prunePartitionsForExpr(table, partCol, alias, where, args)
	keep, ok = andPartitionMasks(keep, ok)(c.prunePartitionsByPoints(table, alias, where, args))
	if !ok {
		return allResult()
	}

	treeNames = make([]string, 0, len(parts))
	partNames = make([]string, 0, len(parts))
	for i, p := range parts {
		if keep[i] {
			treeNames = append(treeNames, table.Name+":"+p.Name)
			partNames = append(partNames, p.Name)
		}
	}
	return treeNames, partNames, len(treeNames) < len(parts)
}

// andPartitionMasks combines two prunings of one condition (each may fail
// to narrow): andPartitionMasks(a, okA)(b, okB).
func andPartitionMasks(a []bool, okA bool) func([]bool, bool) ([]bool, bool) {
	return func(b []bool, okB bool) ([]bool, bool) {
		switch {
		case !okA:
			return b, okB
		case !okB:
			return a, okA
		}
		out := make([]bool, len(a))
		for i := range a {
			out[i] = a[i] && b[i]
		}
		return out, true
	}
}

// prunePartitionsForExpr evaluates a boolean predicate tree over the
// partitioning column and returns (keepMask, narrowed). When narrowed is false,
// no partitions could be excluded by this subexpression (represents ALL).
func prunePartitionsForExpr(table *TableDef, partCol, alias string, expr query.Expression, args []interface{}) ([]bool, bool) {
	if expr == nil {
		return nil, false
	}
	n := len(table.Partition.Partitions)

	switch e := expr.(type) {
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenAnd:
			lMask, lOk := prunePartitionsForExpr(table, partCol, alias, e.Left, args)
			rMask, rOk := prunePartitionsForExpr(table, partCol, alias, e.Right, args)
			if !lOk && !rOk {
				return nil, false
			}
			if !lOk {
				return rMask, true
			}
			if !rOk {
				return lMask, true
			}
			out := make([]bool, n)
			for i := 0; i < n; i++ {
				out[i] = lMask[i] && rMask[i]
			}
			return out, true

		case query.TokenOr:
			lMask, lOk := prunePartitionsForExpr(table, partCol, alias, e.Left, args)
			rMask, rOk := prunePartitionsForExpr(table, partCol, alias, e.Right, args)
			if !lOk || !rOk {
				return nil, false
			}
			out := make([]bool, n)
			for i := 0; i < n; i++ {
				out[i] = lMask[i] || rMask[i]
			}
			return out, true

		case query.TokenEq, query.TokenNullSafeEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			op := e.Operator
			var valExpr query.Expression
			if isPartitionColExpr(e.Left, table.Name, alias, partCol) {
				valExpr = e.Right
			} else if isPartitionColExpr(e.Right, table.Name, alias, partCol) {
				valExpr = e.Left
				op = flipComparisonOp(op)
			} else {
				return nil, false
			}
			val, isConst := evalPartitionConstExpr(valExpr, args)
			if !isConst {
				return nil, false
			}
			return prunePartitionsForComparison(table, partCol, op, val)
		}

	case *query.IsNullExpr:
		if e.Not || !isPartitionColExpr(e.Expr, table.Name, alias, partCol) {
			return nil, false
		}
		return prunePartitionsForNull(table)

	case *query.InExpr:
		if e.Not || e.Subquery != nil || e.Compare != 0 || !isPartitionColExpr(e.Expr, table.Name, alias, partCol) {
			return nil, false
		}
		if len(e.List) == 0 {
			return make([]bool, n), true
		}
		out := make([]bool, n)
		for _, item := range e.List {
			val, isConst := evalPartitionConstExpr(item, args)
			if !isConst {
				return nil, false
			}
			mask, ok := prunePartitionsForComparison(table, partCol, query.TokenEq, val)
			if !ok {
				return nil, false
			}
			for i := 0; i < n; i++ {
				out[i] = out[i] || mask[i]
			}
		}
		return out, true

	case *query.BetweenExpr:
		if e.Not || !isPartitionColExpr(e.Expr, table.Name, alias, partCol) {
			return nil, false
		}
		lo, loConst := evalPartitionConstExpr(e.Lower, args)
		hi, hiConst := evalPartitionConstExpr(e.Upper, args)
		if !loConst || !hiConst {
			return nil, false
		}
		loMask, loOk := prunePartitionsForComparison(table, partCol, query.TokenGte, lo)
		hiMask, hiOk := prunePartitionsForComparison(table, partCol, query.TokenLte, hi)
		if !loOk && !hiOk {
			return nil, false
		}
		if !loOk {
			return hiMask, true
		}
		if !hiOk {
			return loMask, true
		}
		out := make([]bool, n)
		for i := 0; i < n; i++ {
			out[i] = loMask[i] && hiMask[i]
		}
		return out, true
	}

	return nil, false
}

func isPartitionColExpr(expr query.Expression, tableName, alias, partCol string) bool {
	switch e := expr.(type) {
	case *query.Identifier:
		return strings.EqualFold(e.Name, partCol)
	case *query.QualifiedIdentifier:
		if !strings.EqualFold(e.Column, partCol) {
			return false
		}
		return strings.EqualFold(e.Table, tableName) || (alias != "" && strings.EqualFold(e.Table, alias))
	default:
		return false
	}
}

func flipComparisonOp(op query.TokenType) query.TokenType {
	switch op {
	case query.TokenLt:
		return query.TokenGt
	case query.TokenLte:
		return query.TokenGte
	case query.TokenGt:
		return query.TokenLt
	case query.TokenGte:
		return query.TokenLte
	default:
		return op
	}
}

// evalPartitionConstExpr evaluates a pure constant expression (literals, unary
// +/-, or bound placeholder ?) without touching any table columns.
func evalPartitionConstExpr(expr query.Expression, args []interface{}) (interface{}, bool) {
	switch e := expr.(type) {
	case *query.NullLiteral:
		return nil, true
	case *query.NumberLiteral:
		if e.Raw != "" && !strings.ContainsAny(e.Raw, ".eE") {
			if n, ok := parseExactInt64(e.Raw); ok {
				return n, true
			}
		}
		return e.Value, true
	case *query.StringLiteral:
		return e.Value, true
	case *query.BooleanLiteral:
		if e.Value {
			return int64(1), true
		}
		return int64(0), true
	case *query.PlaceholderExpr:
		if args == nil || e.Index < 0 || e.Index >= len(args) {
			return nil, false
		}
		return args[e.Index], true
	case *query.UnaryExpr:
		v, ok := evalPartitionConstExpr(e.Expr, args)
		if !ok || v == nil {
			return nil, ok
		}
		switch e.Operator {
		case query.TokenMinus:
			switch n := v.(type) {
			case int64:
				if n == math.MinInt64 {
					return -float64(n), true
				}
				return -n, true
			case float64:
				return -n, true
			}
		case query.TokenPlus:
			return v, true
		}
	}
	return nil, false
}

func parseExactInt64(s string) (int64, bool) {
	var neg bool
	if len(s) == 0 {
		return 0, false
	}
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false
	}
	var u uint64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if u > (math.MaxUint64-d)/10 {
			return 0, false
		}
		u = u*10 + d
	}
	if neg {
		if u > uint64(math.MaxInt64)+1 {
			return 0, false
		}
		if u == uint64(math.MaxInt64)+1 {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}

func partitionColIsCaseInsensitive(table *TableDef, partCol string) bool {
	if table == nil {
		return false
	}
	if idx := table.GetColumnIndex(partCol); idx >= 0 && idx < len(table.Columns) {
		if col := table.Columns[idx]; col.Collation != "" {
			return strings.HasSuffix(strings.ToLower(col.Collation), "_ci")
		}
	}
	if table.Collation != "" {
		return strings.HasSuffix(strings.ToLower(table.Collation), "_ci")
	}
	return false
}

func prunePartitionsForNull(table *TableDef) ([]bool, bool) {
	parts := table.Partition.Partitions
	mask := make([]bool, len(parts))
	switch table.Partition.Type {
	case query.PartitionTypeRange, query.PartitionTypeHash, query.PartitionTypeKey:
		// Where a NULL goes: the first RANGE partition, HASH's
		// |LLONG_MIN % n|, KEY's hash of NULL (p0 was pruned to while
		// the row was in another partition).
		target, err := table.routePartitionValue(nil)
		if err != nil {
			return nil, false
		}
		for i, p := range parts {
			if table.Name+":"+p.Name == target {
				mask[i] = true
				return mask, true
			}
		}
		return nil, false
	case query.PartitionTypeList:
		listed := false
		for i := range parts {
			if len(parts[i].ListKeys) > 0 {
				listed = true
			}
			for _, k := range parts[i].ListKeys {
				if k == "NULL" {
					mask[i] = true
					break
				}
			}
		}
		if !listed {
			return nil, false
		}
		return mask, true
	}
	return nil, false
}

func prunePartitionsForComparison(table *TableDef, partCol string, op query.TokenType, val interface{}) ([]bool, bool) {
	parts := table.Partition.Partitions
	n := len(parts)

	if val == nil {
		if op == query.TokenNullSafeEq {
			return prunePartitionsForNull(table)
		}
		// Any regular comparison (=, <, <=, >, >=) with NULL yields UNKNOWN -> 0 rows.
		return make([]bool, n), true
	}

	// Case-insensitive string collations can match values with different
	// binary keys than routePartitionValue/Bound, so stay conservative for
	// string comparisons on CI columns.
	if _, isStr := val.(string); isStr && partitionColIsCaseInsensitive(table, partCol) {
		return nil, false
	}

	if op == query.TokenEq || op == query.TokenNullSafeEq {
		// For RANGE, ensure the constant type is compatible with the bound type
		// before trusting routePartitionValue.
		if table.Partition.Type == query.PartitionTypeRange && !partitionValCompatibleWithRange(val, parts) {
			return nil, false
		}
		if table.Partition.Type == query.PartitionTypeHash {
			if _, ok := toFloat64(val); !ok {
				return nil, false
			}
		}
		if table.Partition.Type == query.PartitionTypeKey && table.Partition.KeyHash > 0 && !keyHashPrunable(table, partCol, val) {
			return nil, false
		}
		target, err := table.routePartitionValue(val)
		mask := make([]bool, n)
		if err != nil {
			// Value does not belong to any partition -> 0 partitions can match.
			return mask, true
		}
		prefix := table.Name + ":"
		for i, p := range parts {
			if prefix+p.Name == target {
				mask[i] = true
				break
			}
		}
		return mask, true
	}

	// Range operators (<, <=, >, >=) only prune RANGE partitions.
	if table.Partition.Type != query.PartitionTypeRange {
		return nil, false
	}
	if !partitionValCompatibleWithRange(val, parts) {
		return nil, false
	}

	mask := make([]bool, n)
	for i := 0; i < n; i++ {
		p := &parts[i]
		switch op {
		case query.TokenLt:
			// Partition i holds [B_{i-1}, B_i). Matches col < val iff i == 0 or B_{i-1} < val.
			if i == 0 {
				mask[i] = true
			} else if cmp, ok := compareBoundToValue(&parts[i-1], val); ok && cmp < 0 {
				mask[i] = true
			} else if !ok {
				return nil, false
			}
		case query.TokenLte:
			// Matches col <= val iff i == 0 or B_{i-1} <= val.
			if i == 0 {
				mask[i] = true
			} else if cmp, ok := compareBoundToValue(&parts[i-1], val); ok && cmp <= 0 {
				mask[i] = true
			} else if !ok {
				return nil, false
			}
		case query.TokenGt, query.TokenGte:
			// Partition i holds values strictly < B_i. Matches col > val or col >= val
			// iff p.IsMax or B_i > val.
			if p.IsMax {
				mask[i] = true
			} else if cmp, ok := compareBoundToValue(p, val); ok && cmp > 0 {
				mask[i] = true
			} else if !ok {
				return nil, false
			}
		}
	}
	return mask, true
}

func partitionValCompatibleWithRange(val interface{}, parts []PartitionDef) bool {
	hasStringBound := false
	hasIntBound := false
	for i := range parts {
		if parts[i].IsMax {
			continue
		}
		if parts[i].Bound != "" {
			hasStringBound = true
		} else {
			hasIntBound = true
		}
	}
	if hasStringBound && hasIntBound {
		return false
	}
	if hasStringBound {
		switch val.(type) {
		case string, time.Time:
			return true
		default:
			return false
		}
	}
	// Integer / numeric range bounds
	_, ok := toFloat64(val)
	return ok
}

// compareBoundToValue compares partition upper bound p against val:
// returns -1 if bound < val, 0 if bound == val, +1 if bound > val.
func compareBoundToValue(p *PartitionDef, val interface{}) (int, bool) {
	if p.IsMax {
		return 1, true
	}
	if p.Bound != "" {
		return compareValues(p.Bound, val), true
	}
	if p.MaxValue == math.MaxInt64 {
		return 1, true
	}
	switch v := val.(type) {
	case int:
		return cmpInt64(p.MaxValue, int64(v)), true
	case int64:
		return cmpInt64(p.MaxValue, v), true
	case int32:
		return cmpInt64(p.MaxValue, int64(v)), true
	case uint64:
		if p.MaxValue < 0 {
			return -1, true
		}
		if uint64(p.MaxValue) < v {
			return -1, true
		}
		if uint64(p.MaxValue) > v {
			return 1, true
		}
		return 0, true
	}
	f, ok := toFloat64(val)
	if !ok {
		return 0, false
	}
	bf := float64(p.MaxValue)
	if bf < f {
		return -1, true
	}
	if bf > f {
		return 1, true
	}
	return 0, true
}

// monotonicPartExpr holds the parsed form of a single-argument monotonic
// RANGE partitioning expression such as YEAR(d), TO_DAYS(d), or UNIX_TIMESTAMP(d).
type monotonicPartExpr struct {
	fn  string // uppercase: "YEAR", "TO_DAYS", "UNIX_TIMESTAMP"
	col string // referenced column name
}

func parseMonotonicPartExpr(exprText string) (monotonicPartExpr, bool) {
	cached, ok := partitionExprs.Load(exprText)
	if !ok {
		e, err := query.ParseExpression(exprText)
		if err != nil {
			return monotonicPartExpr{}, false
		}
		cached, _ = partitionExprs.LoadOrStore(exprText, e)
	}
	fc, ok := cached.(*query.FunctionCall)
	if !ok || len(fc.Args) != 1 {
		return monotonicPartExpr{}, false
	}
	fn := strings.ToUpper(fc.Name)
	switch fn {
	case "YEAR", "TO_DAYS", "UNIX_TIMESTAMP":
	default:
		return monotonicPartExpr{}, false
	}
	id, ok := fc.Args[0].(*query.Identifier)
	if !ok || id.Name == "" {
		return monotonicPartExpr{}, false
	}
	return monotonicPartExpr{fn: fn, col: id.Name}, true
}

func (m monotonicPartExpr) eval(v interface{}) (interface{}, bool) {
	if v == nil {
		return nil, true
	}
	handler, ok := scalarFunctionHandlers[m.fn]
	if !ok {
		return nil, false
	}
	out, err := handler([]interface{}{v})
	if err != nil {
		return nil, false
	}
	return out, true
}

// startsValue reports whether v, compared with the column, is the first
// instant of its value of m.fn: col < v then holds only below that value.
func (m monotonicPartExpr) startsValue(table *TableDef, v interface{}) bool {
	if m.fn != "YEAR" && m.fn != "TO_DAYS" {
		return false
	}
	idx := table.GetColumnIndex(m.col)
	if idx < 0 {
		return false
	}
	stored, ok := partitionPointValue(&table.Columns[idx], v)
	text, isText := stored.(string)
	if !ok || !isText || len(text) < 10 || text[4] != '-' || text[7] != '-' {
		return false
	}
	if rest := strings.TrimRight(strings.TrimPrefix(strings.TrimPrefix(text[10:], " 00:00:00"), "."), "0"); rest != "" {
		return false // a time of day past midnight
	}
	if m.fn == "YEAR" && text[5:10] != "01-01" {
		return false
	}
	// The value mapped is v's own: a fraction the column rounds into the
	// next day must not make the bound strict.
	a, okA := m.eval(v)
	b, okB := m.eval(stored)
	return okA && okB && a != nil && compareValues(a, b) == 0
}

func (m monotonicPartExpr) matchesCall(expr query.Expression, tableName, alias string) bool {
	fc, ok := expr.(*query.FunctionCall)
	if !ok || len(fc.Args) != 1 || !strings.EqualFold(fc.Name, m.fn) {
		return false
	}
	return isPartitionColExpr(fc.Args[0], tableName, alias, m.col)
}

func pruneMonotonicExprPartitions(table *TableDef, alias string, where query.Expression, args []interface{}) ([]bool, bool) {
	if table.Partition.Type != query.PartitionTypeRange {
		return nil, false
	}
	mp, ok := parseMonotonicPartExpr(table.Partition.Expr)
	if !ok {
		return nil, false
	}
	return pruneMonotonicExpr(table, mp, alias, where, args)
}

func pruneMonotonicExpr(table *TableDef, mp monotonicPartExpr, alias string, expr query.Expression, args []interface{}) ([]bool, bool) {
	if expr == nil {
		return nil, false
	}
	n := len(table.Partition.Partitions)
	switch e := expr.(type) {
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenAnd:
			lMask, lOk := pruneMonotonicExpr(table, mp, alias, e.Left, args)
			rMask, rOk := pruneMonotonicExpr(table, mp, alias, e.Right, args)
			if !lOk && !rOk {
				return nil, false
			}
			if !lOk {
				return rMask, true
			}
			if !rOk {
				return lMask, true
			}
			out := make([]bool, n)
			for i := 0; i < n; i++ {
				out[i] = lMask[i] && rMask[i]
			}
			return out, true

		case query.TokenOr:
			lMask, lOk := pruneMonotonicExpr(table, mp, alias, e.Left, args)
			rMask, rOk := pruneMonotonicExpr(table, mp, alias, e.Right, args)
			if !lOk || !rOk {
				return nil, false
			}
			out := make([]bool, n)
			for i := 0; i < n; i++ {
				out[i] = lMask[i] || rMask[i]
			}
			return out, true

		case query.TokenEq, query.TokenNullSafeEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			op := e.Operator
			var valExpr query.Expression
			direct := false
			switch {
			case mp.matchesCall(e.Left, table.Name, alias):
				valExpr, direct = e.Right, true
			case mp.matchesCall(e.Right, table.Name, alias):
				valExpr, op, direct = e.Left, flipComparisonOp(op), true
			case isPartitionColExpr(e.Left, table.Name, alias, mp.col):
				valExpr = e.Right
			case isPartitionColExpr(e.Right, table.Name, alias, mp.col):
				valExpr, op = e.Left, flipComparisonOp(op)
			default:
				return nil, false
			}
			val, isConst := evalPartitionConstExpr(valExpr, args)
			if !isConst {
				return nil, false
			}
			if direct {
				return prunePartitionsForComparison(table, mp.col, op, val)
			}
			if val == nil {
				if op == query.TokenNullSafeEq {
					return prunePartitionsForNull(table)
				}
				return make([]bool, n), true
			}
			mapped, okEval := mp.eval(val)
			if !okEval || mapped == nil {
				return nil, false
			}
			// Non-strict monotonicity: col < hi implies f(col) <= f(hi),
			// and col > lo implies f(col) >= f(lo); col < hi implies
			// f(col) < f(hi) when hi starts its value of f (YEAR of
			// January 1st at midnight, TO_DAYS of a midnight), as MySQL's
			// val_int_endpoint has it.
			if op == query.TokenLt && !mp.startsValue(table, val) {
				op = query.TokenLte
			} else if op == query.TokenGt {
				op = query.TokenGte
			}
			return prunePartitionsForComparison(table, mp.col, op, mapped)
		}

	case *query.IsNullExpr:
		if e.Not || !isPartitionColExpr(e.Expr, table.Name, alias, mp.col) {
			return nil, false
		}
		return prunePartitionsForNull(table)

	case *query.BetweenExpr:
		if e.Not {
			return nil, false
		}
		direct := mp.matchesCall(e.Expr, table.Name, alias)
		if !direct && !isPartitionColExpr(e.Expr, table.Name, alias, mp.col) {
			return nil, false
		}
		lo, loConst := evalPartitionConstExpr(e.Lower, args)
		hi, hiConst := evalPartitionConstExpr(e.Upper, args)
		if !loConst || !hiConst || lo == nil || hi == nil {
			return nil, false
		}
		if !direct {
			var okLo, okHi bool
			lo, okLo = mp.eval(lo)
			hi, okHi = mp.eval(hi)
			if !okLo || !okHi || lo == nil || hi == nil {
				return nil, false
			}
		}
		loMask, loOk := prunePartitionsForComparison(table, mp.col, query.TokenGte, lo)
		hiMask, hiOk := prunePartitionsForComparison(table, mp.col, query.TokenLte, hi)
		if !loOk && !hiOk {
			return nil, false
		}
		if !loOk {
			return hiMask, true
		}
		if !hiOk {
			return loMask, true
		}
		out := make([]bool, n)
		for i := 0; i < n; i++ {
			out[i] = loMask[i] && hiMask[i]
		}
		return out, true

	case *query.InExpr:
		if e.Not || e.Subquery != nil || e.Compare != 0 || len(e.List) == 0 {
			return nil, false
		}
		direct := mp.matchesCall(e.Expr, table.Name, alias)
		if !direct && !isPartitionColExpr(e.Expr, table.Name, alias, mp.col) {
			return nil, false
		}
		out := make([]bool, n)
		for _, item := range e.List {
			val, isConst := evalPartitionConstExpr(item, args)
			if !isConst {
				return nil, false
			}
			if !direct && val != nil {
				mapped, okEval := mp.eval(val)
				if !okEval || mapped == nil {
					return nil, false
				}
				val = mapped
			}
			mask, ok := prunePartitionsForComparison(table, mp.col, query.TokenEq, val)
			if !ok {
				return nil, false
			}
			for i := 0; i < n; i++ {
				out[i] = out[i] || mask[i]
			}
		}
		return out, true
	}
	return nil, false
}
