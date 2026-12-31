package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Partition pruning by points: the values a WHERE leaves the partitioning
// column (equalities, IN lists, IS NULL, and integer ranges of at most
// maxPartitionWalk values, as MySQL's partition pruning walks short
// intervals, MAX_RANGE_TO_WALK) are each routed to their partition, the
// way INSERT routes a row (partitionValue, routePartitionValue). This
// prunes what comparing with partition bounds cannot: expression
// partitioning that is not monotonic (LIST (MONTH(d)), HASH (YEAR(d)),
// RANGE (id DIV 10)) and short ranges of HASH, KEY and LIST partitioning.
//
// A point is the value a write stores for the constant (the conversion
// index lookups use, partitionPointValue), so a row comparing equal to the
// constant holds it; only INTEGER and DATE/DATETIME/TIMESTAMP columns
// qualify, and expressions only of functions whose value depends on their
// argument alone (partitionPointFunctions). Anything else, or a point
// whose conversion or routing raises a warning, prunes nothing.

const maxPartitionWalk = 32

// partitionPointFunctions are the functions MySQL allows in partitioning
// expressions whose value depends on the argument alone (UNIX_TIMESTAMP
// reads the session's time zone).
var partitionPointFunctions = map[string]bool{
	"ABS": true, "CEILING": true, "CEIL": true, "DATEDIFF": true, "DAY": true,
	"DAYOFMONTH": true, "DAYOFWEEK": true, "DAYOFYEAR": true, "FLOOR": true,
	"HOUR": true, "MICROSECOND": true, "MINUTE": true, "MOD": true,
	"MONTH": true, "QUARTER": true, "SECOND": true, "TIME_TO_SEC": true,
	"TO_DAYS": true, "TO_SECONDS": true, "WEEKDAY": true, "YEAR": true,
	"YEARWEEK": true, "INTDIV": true, "EXTRACT_TIME": true,
}

// partitionPoints is what a condition leaves of the partitioning column:
// every value (all), a list of points (nil is NULL), or an integer range
// (rng; open ends unless loSet/hiSet).
type partitionPoints struct {
	all          bool
	pts          []interface{}
	rng          bool
	lo, hi       int64
	loSet, hiSet bool
}

var everyPoint = partitionPoints{all: true}

// prunePartitionsByPoints returns the partitions the points of where may
// hold, or false when it cannot narrow them.
func (c *Catalog) prunePartitionsByPoints(table *TableDef, alias string, where query.Expression, args []interface{}) ([]bool, bool) {
	info := table.Partition
	var colName string
	if info.Expr != "" {
		expr, ok := parsedPartitionExpr(info.Expr)
		if !ok {
			return nil, false
		}
		name, ok := pointPartitionColumn(expr)
		if !ok {
			return nil, false
		}
		colName = name
	} else {
		if len(info.Columns) > 1 {
			return nil, false
		}
		colName = info.Column
		if colName == "" && info.Type == query.PartitionTypeKey && len(table.PrimaryKey) == 1 {
			colName = table.PrimaryKey[0]
		}
		if colName == "" {
			return nil, false
		}
	}
	idx := table.GetColumnIndex(colName)
	if idx < 0 {
		return nil, false
	}
	col := &table.Columns[idx]
	integer := strings.EqualFold(col.Type, "INTEGER")
	if !integer {
		l := declaredLimitsFor(col.SQLType)
		if col.SQLType == "" || l.temporal == temporalNone {
			return nil, false
		}
	}
	pp := c.partitionPointsOf(table, col, integer, alias, where, args)
	if pp.all {
		return nil, false
	}
	pp, ok := pp.walked()
	if !ok {
		return nil, false
	}
	n := len(info.Partitions)
	out := make([]bool, n)
	row := make([]interface{}, len(table.Columns))
	for _, p := range pp.pts {
		if info.Expr == "" {
			var mask []bool
			var ok bool
			if p == nil {
				mask, ok = prunePartitionsForNull(table)
			} else {
				mask, ok = prunePartitionsForComparison(table, colName, query.TokenEq, p)
			}
			if !ok {
				return nil, false
			}
			for i := range out {
				out[i] = out[i] || mask[i]
			}
			continue
		}
		row[idx] = p
		var name string
		var routeErr error
		clean := quietly(func() error {
			v, err := c.partitionValue(table, row)
			if err != nil {
				return err
			}
			name, routeErr = table.routePartitionValue(v)
			return nil
		})
		if !clean {
			return nil, false
		}
		if routeErr != nil {
			continue // no partition takes it: no row holds it
		}
		for i, part := range info.Partitions {
			if table.Name+":"+part.Name == name {
				out[i] = true
			}
		}
	}
	return out, true
}

// pointPartitionColumn returns the one column a partitioning expression
// reads, if it reads one through partitionPointFunctions and arithmetic.
func pointPartitionColumn(expr query.Expression) (string, bool) {
	name := ""
	ok := true
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		if !ok {
			return
		}
		switch x := e.(type) {
		case *query.Identifier:
			if name != "" && !strings.EqualFold(name, x.Name) {
				ok = false
			}
			name = x.Name
		case *query.NumberLiteral, *query.StringLiteral:
		case *query.UnaryExpr:
			walk(x.Expr)
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenPercent:
				walk(x.Left)
				walk(x.Right)
			default:
				ok = false
			}
		case *query.FunctionCall:
			if !partitionPointFunctions[strings.ToUpper(x.Name)] || x.Distinct {
				ok = false
				return
			}
			for _, a := range x.Args {
				walk(a)
			}
		default:
			ok = false
		}
	}
	walk(expr)
	return name, ok && name != ""
}

func parsedPartitionExpr(text string) (query.Expression, bool) {
	cached, ok := partitionExprs.Load(text)
	if !ok {
		e, err := query.ParseExpression(text)
		if err != nil {
			return nil, false
		}
		cached, _ = partitionExprs.LoadOrStore(text, e)
	}
	e, ok := cached.(query.Expression)
	return e, ok
}

// partitionPointValue converts a constant compared with col to the value a
// write stores for it, as index lookups do; false when that is not clean.
func partitionPointValue(col *ColumnDef, v interface{}) (interface{}, bool) {
	var out interface{}
	ok := false
	clean := quietly(func() error {
		out, ok = coerceValueForColumnType(datetimeSearchValue(col, v), col.Type)
		return nil
	})
	return out, clean && ok
}

// partitionPointsOf is what expr leaves of col (named colName).
func (c *Catalog) partitionPointsOf(table *TableDef, col *ColumnDef, integer bool, alias string, expr query.Expression, args []interface{}) partitionPoints {
	isCol := func(e query.Expression) bool { return isPartitionColExpr(e, table.Name, alias, col.Name) }
	point := func(e query.Expression) (interface{}, bool) {
		v, ok := evalPartitionConstExpr(e, args)
		if !ok {
			return nil, false
		}
		if v == nil {
			return nil, true
		}
		return partitionPointValue(col, v)
	}
	switch e := expr.(type) {
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenAnd:
			return intersectPoints(
				c.partitionPointsOf(table, col, integer, alias, e.Left, args),
				c.partitionPointsOf(table, col, integer, alias, e.Right, args))
		case query.TokenOr:
			return unitePoints(
				c.partitionPointsOf(table, col, integer, alias, e.Left, args),
				c.partitionPointsOf(table, col, integer, alias, e.Right, args))
		case query.TokenEq, query.TokenNullSafeEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			op := e.Operator
			var valExpr query.Expression
			switch {
			case isCol(e.Left):
				valExpr = e.Right
			case isCol(e.Right):
				valExpr, op = e.Left, flipComparisonOp(op)
			default:
				return everyPoint
			}
			v, ok := point(valExpr)
			if !ok {
				return everyPoint
			}
			if v == nil {
				if op == query.TokenNullSafeEq {
					return partitionPoints{pts: []interface{}{nil}}
				}
				return partitionPoints{} // a comparison with NULL holds for no row
			}
			if op == query.TokenEq || op == query.TokenNullSafeEq {
				return partitionPoints{pts: []interface{}{v}}
			}
			n, isInt := v.(int64)
			if !integer || !isInt {
				return everyPoint
			}
			return intRangePoints(op, n)
		}
	case *query.IsNullExpr:
		if !e.Not && isCol(e.Expr) {
			return partitionPoints{pts: []interface{}{nil}}
		}
	case *query.InExpr:
		if e.Not || e.Subquery != nil || e.Compare != 0 || !isCol(e.Expr) {
			return everyPoint
		}
		var pts []interface{}
		for _, item := range e.List {
			v, ok := point(item)
			if !ok {
				return everyPoint
			}
			if v != nil { // x IN (NULL) holds for no row
				pts = append(pts, v)
			}
		}
		return partitionPoints{pts: pts}
	case *query.BetweenExpr:
		if e.Not || !integer || !isCol(e.Expr) {
			return everyPoint
		}
		lo, okLo := point(e.Lower)
		hi, okHi := point(e.Upper)
		l, isLo := lo.(int64)
		h, isHi := hi.(int64)
		if !okLo || !okHi || !isLo || !isHi {
			return everyPoint
		}
		return intersectPoints(intRangePoints(query.TokenGte, l), intRangePoints(query.TokenLte, h))
	}
	return everyPoint
}

// intRangePoints is the range col op n of an integer column.
func intRangePoints(op query.TokenType, n int64) partitionPoints {
	const maxInt, minInt = int64(^uint64(0) >> 1), -int64(^uint64(0)>>1) - 1
	switch op {
	case query.TokenLt:
		if n == minInt {
			return partitionPoints{}
		}
		return partitionPoints{rng: true, hi: n - 1, hiSet: true}
	case query.TokenLte:
		return partitionPoints{rng: true, hi: n, hiSet: true}
	case query.TokenGt:
		if n == maxInt {
			return partitionPoints{}
		}
		return partitionPoints{rng: true, lo: n + 1, loSet: true}
	case query.TokenGte:
		return partitionPoints{rng: true, lo: n, loSet: true}
	}
	return everyPoint
}

// inRange reports whether point p lies in range r.
func (r partitionPoints) inRange(p interface{}) bool {
	n, ok := p.(int64)
	if !ok {
		return false
	}
	return (!r.loSet || n >= r.lo) && (!r.hiSet || n <= r.hi)
}

// intersectPoints is what both a and b leave (a superset of it: of two
// point lists the shorter is kept, as AND only narrows it).
func intersectPoints(a, b partitionPoints) partitionPoints {
	switch {
	case a.all:
		return b
	case b.all:
		return a
	case a.rng && b.rng:
		r := a
		if b.loSet && (!r.loSet || b.lo > r.lo) {
			r.lo, r.loSet = b.lo, true
		}
		if b.hiSet && (!r.hiSet || b.hi < r.hi) {
			r.hi, r.hiSet = b.hi, true
		}
		if r.loSet && r.hiSet && r.lo > r.hi {
			return partitionPoints{}
		}
		return r
	case a.rng || b.rng:
		r, p := a, b
		if b.rng {
			r, p = b, a
		}
		var pts []interface{}
		for _, v := range p.pts {
			if r.inRange(v) {
				pts = append(pts, v)
			}
		}
		return partitionPoints{pts: pts}
	case len(a.pts) <= len(b.pts):
		return a
	default:
		return b
	}
}

// unitePoints is what a or b leaves.
func unitePoints(a, b partitionPoints) partitionPoints {
	if a.all || b.all {
		return everyPoint
	}
	a, okA := a.walked()
	b, okB := b.walked()
	if !okA || !okB {
		return everyPoint
	}
	return partitionPoints{pts: append(append([]interface{}(nil), a.pts...), b.pts...)}
}

// walked turns a short closed range into its points.
func (r partitionPoints) walked() (partitionPoints, bool) {
	if !r.rng {
		return r, true
	}
	if !r.loSet || !r.hiSet || uint64(r.hi)-uint64(r.lo) >= maxPartitionWalk {
		return r, false
	}
	var pts []interface{}
	for v := r.lo; ; v++ {
		pts = append(pts, v)
		if v == r.hi { // r.hi may be the int64 maximum
			break
		}
	}
	return partitionPoints{pts: pts}, true
}

// quietly runs fn with its warnings and conversion errors kept from the
// statement, reporting whether it ran without error, warning or
// conversion error.
func quietly(fn func() error) bool {
	noisy, _ := quietRowFilter(func([]interface{}) (bool, error) {
		return false, fn()
	}, false)(nil)
	return !noisy
}

// pruneRangeColumnsPrefix prunes RANGE COLUMNS over several columns by
// conditions on the first: partition i holds the tuples from bound i-1 up
// to bound i, so it may hold a first value in [lo, hi] only when bound
// i-1 starts at or below hi and bound i at or above lo (MAXVALUE above
// every value). Values compare as routing compares them (compareValues,
// folded under the column's collation); a NULL first value routes to the
// first partition (tupleBelowBound).
func (c *Catalog) pruneRangeColumnsPrefix(table *TableDef, alias string, where query.Expression, args []interface{}) ([]bool, bool) {
	info := table.Partition
	if info.Type != query.PartitionTypeRange || !info.ColumnsForm || len(info.Columns) < 2 {
		return nil, false
	}
	idx := table.GetColumnIndex(info.Columns[0])
	if idx < 0 {
		return nil, false
	}
	col := &table.Columns[idx]
	integer := strings.EqualFold(col.Type, "INTEGER")
	text := strings.EqualFold(col.Type, "TEXT") && declaredLimitsFor(col.SQLType).temporal == temporalNone
	if col.SQLType == "" && !integer {
		return nil, false
	}
	var fold foldKind
	if folds := table.partitionFolds(); len(folds) > 0 {
		fold = folds[0]
	}
	first := func(i int) interface{} {
		b := info.Partitions[i].Bounds
		if info.Partitions[i].IsMax || len(b) == 0 {
			return maxValueBound
		}
		return foldPartitionText(fold, b[0])
	}
	value := func(e query.Expression) (interface{}, bool) {
		v, ok := evalPartitionConstExpr(e, args)
		if !ok || v == nil {
			return v, ok
		}
		if text {
			s, isStr := v.(string)
			if !isStr {
				return nil, false // text compared with a number compares numbers
			}
			return foldPartitionText(fold, s), true
		}
		return partitionPointValue(col, v)
	}
	n := len(info.Partitions)
	// span keeps the partitions that may hold a first value in [lo, hi]
	// (nil: unbounded).
	span := func(lo, hi interface{}) []bool {
		out := make([]bool, n)
		for i := range out {
			lowOK := i == 0 || hi == nil
			if !lowOK {
				if b := first(i - 1); !isMaxBound(b) {
					lowOK = compareValues(b, hi) <= 0
				}
			}
			highOK := lo == nil
			if !highOK {
				b := first(i)
				highOK = isMaxBound(b) || compareValues(b, lo) >= 0
			}
			out[i] = lowOK && highOK
		}
		return out
	}
	nullOnly := func() []bool {
		out := make([]bool, n)
		out[0] = true
		return out
	}
	isCol := func(e query.Expression) bool { return isPartitionColExpr(e, table.Name, alias, col.Name) }
	var walk func(e query.Expression) ([]bool, bool)
	walk = func(e query.Expression) ([]bool, bool) {
		switch x := e.(type) {
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenAnd:
				l, okL := walk(x.Left)
				return andPartitionMasks(l, okL)(walk(x.Right))
			case query.TokenOr:
				l, okL := walk(x.Left)
				r, okR := walk(x.Right)
				if !okL || !okR {
					return nil, false
				}
				out := make([]bool, n)
				for i := range out {
					out[i] = l[i] || r[i]
				}
				return out, true
			case query.TokenEq, query.TokenNullSafeEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
				op := x.Operator
				var valExpr query.Expression
				switch {
				case isCol(x.Left):
					valExpr = x.Right
				case isCol(x.Right):
					valExpr, op = x.Left, flipComparisonOp(op)
				default:
					return nil, false
				}
				v, ok := value(valExpr)
				if !ok {
					return nil, false
				}
				if v == nil {
					if op == query.TokenNullSafeEq {
						return nullOnly(), true
					}
					return make([]bool, n), true
				}
				switch op {
				case query.TokenEq, query.TokenNullSafeEq:
					return span(v, v), true
				case query.TokenLt, query.TokenLte:
					return span(nil, v), true
				default:
					return span(v, nil), true
				}
			}
		case *query.IsNullExpr:
			if !x.Not && isCol(x.Expr) {
				return nullOnly(), true
			}
		case *query.InExpr:
			if x.Not || x.Subquery != nil || x.Compare != 0 || !isCol(x.Expr) {
				return nil, false
			}
			out := make([]bool, n)
			for _, item := range x.List {
				v, ok := value(item)
				if !ok {
					return nil, false
				}
				if v == nil {
					continue
				}
				for i, keep := range span(v, v) {
					out[i] = out[i] || keep
				}
			}
			return out, true
		case *query.BetweenExpr:
			if x.Not || !isCol(x.Expr) {
				return nil, false
			}
			lo, okLo := value(x.Lower)
			hi, okHi := value(x.Upper)
			if !okLo || !okHi {
				return nil, false
			}
			if lo == nil || hi == nil {
				return make([]bool, n), true
			}
			return span(lo, hi), true
		}
		return nil, false
	}
	return walk(where)
}

// partitionTextColumn reports whether col holds character text (not a
// temporal type stored as text).
func partitionTextColumn(col *ColumnDef) bool {
	return strings.EqualFold(col.Type, "TEXT") && col.SQLType != "" &&
		declaredLimitsFor(col.SQLType).temporal == temporalNone && !declaredLimitsFor(col.SQLType).isChar &&
		!binaryDataType(col.SQLType)
}

// maxPartitionTuples bounds the tuples prunePartitionTuples routes.
const maxPartitionTuples = 256

// prunePartitionTuples prunes LIST COLUMNS and KEY over several columns:
// the WHERE leaves each column a set of points (a superset of the values
// its rows hold), and every tuple of those points is routed as INSERT
// routes a row. Text columns take part in LIST COLUMNS only, whose routing
// compares them under their collations (KEY hashes the text as stored).
func (c *Catalog) prunePartitionTuples(table *TableDef, alias string, where query.Expression, args []interface{}) ([]bool, bool) {
	info := table.Partition
	cols := table.partitionTupleColumns()
	if len(cols) < 2 || (info.Type != query.PartitionTypeList && info.Type != query.PartitionTypeKey) {
		return nil, false
	}
	sets := make([][]interface{}, len(cols))
	total := 1
	for j, name := range cols {
		idx := table.GetColumnIndex(name)
		if idx < 0 {
			return nil, false
		}
		col := &table.Columns[idx]
		integer := strings.EqualFold(col.Type, "INTEGER")
		temporal := col.SQLType != "" && declaredLimitsFor(col.SQLType).temporal != temporalNone
		text := info.Type == query.PartitionTypeList && partitionTextColumn(col)
		if !integer && !temporal && !text {
			return nil, false
		}
		pp := c.partitionPointsOf(table, col, integer, alias, where, args)
		if pp.all {
			return nil, false
		}
		pp, ok := pp.walked()
		if !ok {
			return nil, false
		}
		sets[j] = pp.pts
		total *= len(pp.pts)
		if total > maxPartitionTuples {
			return nil, false
		}
	}
	out := make([]bool, len(info.Partitions))
	if total == 0 {
		return out, true // no row matches
	}
	pick := make([]int, len(cols))
	for {
		tuple := make([]interface{}, len(cols))
		for j := range cols {
			tuple[j] = sets[j][pick[j]]
		}
		var name string
		var routeErr error
		if !quietly(func() error {
			name, routeErr = table.routePartitionValue(tuple)
			return nil
		}) {
			return nil, false
		}
		if routeErr == nil { // no partition takes it: no row holds it
			for i, part := range info.Partitions {
				if table.Name+":"+part.Name == name {
					out[i] = true
				}
			}
		}
		j := len(cols) - 1
		for ; j >= 0; j-- {
			if pick[j]++; pick[j] < len(sets[j]) {
				break
			}
			pick[j] = 0
		}
		if j < 0 {
			return out, true
		}
	}
}
