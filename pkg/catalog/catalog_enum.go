package catalog

import (
	"strconv"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ENUM columns sort by the position of their value in the declaration, as
// in MySQL: ENUM('pending','active','done') orders pending < active < done,
// not alphabetically. The values come from the declared type
// (ColumnDef.SQLType).

var enumValuesCache sync.Map // SQLType -> []string (nil: not an ENUM)

// enumValues returns the values of an ENUM type, or nil.
func enumValues(sqlType string) []string {
	if !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sqlType)), "ENUM") {
		return nil
	}
	return listTypeValues(sqlType)
}

// setValues returns the members of a SET(...) declared type, nil for other
// types.
func setValues(sqlType string) []string {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	if !strings.HasPrefix(t, "SET") || !strings.HasPrefix(strings.TrimSpace(t[3:]), "(") {
		return nil
	}
	return listTypeValues(sqlType)
}

// listTypeValues returns the quoted values of an ENUM(...) or SET(...)
// declared type.
func listTypeValues(sqlType string) []string {
	if v, ok := enumValuesCache.Load(sqlType); ok {
		return v.([]string)
	}
	var values []string
	if open, end := strings.IndexByte(sqlType, '('), strings.LastIndexByte(sqlType, ')'); open > 0 && end > open {
		if tokens, err := query.Tokenize(sqlType[open+1 : end]); err == nil {
			for _, t := range tokens {
				if t.Type == query.TokenString {
					values = append(values, strings.TrimRight(t.Literal, " ")) // MySQL drops members' trailing spaces
				}
			}
		}
	}
	enumValuesCache.Store(sqlType, values)
	return values
}

// setOrderMarker starts the member list orderValues gives a SET column,
// telling enumOrdinal to read values as bit masks.
const setOrderMarker = "\x00SET"

var setOrderCache sync.Map // SQLType -> []string (marker + members)

// orderValues is what ORDER BY, GROUP BY WITH ROLLUP and grouped sorts
// order a column's values by: an ENUM's values (by position) or, for a SET,
// its members after setOrderMarker (by bit mask, as MySQL sorts SET
// columns: ” < 'b' < 'a,c' of SET('a','b','c')); nil for other types.
func orderValues(sqlType string) []string {
	if values := enumValues(sqlType); values != nil {
		return values
	}
	if v, ok := setOrderCache.Load(sqlType); ok {
		return v.([]string)
	}
	members := setValues(sqlType)
	if members == nil {
		return nil
	}
	values := append([]string{setOrderMarker}, members...)
	setOrderCache.Store(sqlType, values)
	return values
}

// enumOrdinal is v's 1-based position in values (0 for a value not in it,
// MySQL's index of the empty error value); for orderValues of a SET, its
// bit mask.
func enumOrdinal(values []string, v interface{}) int64 {
	if len(values) > 0 && values[0] == setOrderMarker {
		return setBitmask(values[1:], v)
	}
	s, ok := toString(v)
	if !ok {
		s = ValueToStringKey(v)
	}
	for i, e := range values {
		if strings.EqualFold(e, s) {
			return int64(i + 1)
		}
	}
	return 0
}

// markEnumSelectCols records the values of result columns that are plain
// ENUM columns of table (grouped queries; markFoldingSelectColsExprs does it
// for the others).
func markEnumSelectCols(cols []selectColInfo, table *TableDef) {
	if table == nil {
		return
	}
	for i := range cols {
		ci := &cols[i]
		if ci.isAggregate && !ci.isWindow {
			// MIN/MAX of an ENUM column keep its type: ORDER BY MAX(e)
			// sorts by position, as MySQL's temporary table field does
			// (the aggregate itself compares the texts).
			if extremeAggregates[strings.ToUpper(ci.aggregateType)] {
				name := ci.aggregateCol
				switch a := ci.aggregateExpr.(type) {
				case *query.Identifier:
					name = a.Name
				case *query.QualifiedIdentifier:
					name = a.Column
				case nil:
				default:
					name = ""
				}
				if j := table.GetColumnIndex(name); name != "" && j >= 0 && enumValues(table.Columns[j].SQLType) != nil {
					ci.enum = orderValues(table.Columns[j].SQLType)
				}
			}
			continue
		}
		if ci.isAggregate || ci.isWindow || ci.hasEmbeddedAgg || ci.index < 0 || ci.index >= len(table.Columns) {
			continue
		}
		switch ci.originalExpr.(type) {
		case nil, *query.Identifier, *query.QualifiedIdentifier:
			ci.enum = orderValues(table.Columns[ci.index].SQLType)
			ci.jsonKind = columnJSONKind(&table.Columns[ci.index])
		}
	}
}

// In a number context an ENUM value is its position, as in MySQL: st + 0
// is 2 for the second value, st = 2 and st IN (1, 3) compare positions,
// and a number written to an ENUM column stores the value at that
// position. The value was used as its text, so st + 0 was 0 and st = 2
// matched nothing.

// EnumOrdinal implements query.EnumEvaluator: v as its position when e
// is a reference to an ENUM column (ok false otherwise).
func (ctx *EvalContext) EnumOrdinal(e query.Expression, v interface{}) (interface{}, bool) {
	if n, ok := daynameNumber(e, v); ok {
		return n, true
	}
	if ctx.Catalog == nil || !ctx.Catalog.enumColumns.Load() {
		return v, false
	}
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	default:
		return v, false
	}
	if col == nil {
		return v, false
	}
	values := enumValues(col.SQLType)
	if values == nil {
		// A SET value in a number context is its bit mask: member k
		// (1-based) is bit k-1 ('x,z' of SET('x','y','z') is 5).
		members := setValues(col.SQLType)
		if members == nil {
			return v, false
		}
		if v == nil {
			return nil, true
		}
		return setBitmask(members, v), true
	}
	if v == nil {
		return nil, true
	}
	return enumOrdinal(values, v), true
}

// SetMemberPosition implements query.SetMemberEvaluator: FIND_IN_SET of a
// constant in a SET column is the member's position in the column's
// definition when the value holds it, as MySQL computes it by bits
// (FIND_IN_SET('c', 'a,c') of SET('a','b','c') is 3, not 2).
func (ctx *EvalContext) SetMemberPosition(e query.Expression, needle, v interface{}) (interface{}, bool) {
	if ctx.Catalog == nil || !ctx.Catalog.enumColumns.Load() {
		return nil, false
	}
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil {
		return nil, false
	}
	members := setValues(col.SQLType)
	if members == nil {
		return nil, false
	}
	if needle == nil || v == nil {
		return nil, true
	}
	s := ValueToStringKey(needle)
	if strings.Contains(s, ",") {
		return int64(0), true
	}
	idx, ok := setMemberIndex(members, s)
	if !ok || idx >= 63 || setBitmask(members, v)&(1<<idx) == 0 {
		return int64(0), true
	}
	return int64(idx + 1), true
}

// ListTypeSortKey is v's sort key under declared type sqlType when it is
// an ENUM (its position) or SET (its bit mask), as MySQL orders such
// values; ok false for other types and NULL. Set operations whose column
// keeps an ENUM type (beside NULL branches) sort by it.
func ListTypeSortKey(sqlType string, v interface{}) (int64, bool) {
	if v == nil {
		return 0, false
	}
	if values := enumValues(sqlType); values != nil {
		return enumOrdinal(values, v), true
	}
	if members := setValues(sqlType); members != nil {
		return setBitmask(members, v), true
	}
	return 0, false
}

// setBitmask is the bit mask of a SET column's value.
func setBitmask(members []string, v interface{}) int64 {
	s, ok := toString(v)
	if !ok {
		s = ValueToStringKey(v)
	}
	var mask int64
	if s == "" {
		return 0
	}
	for _, part := range strings.Split(s, ",") {
		for i, m := range members {
			if strings.EqualFold(m, part) && i < 63 {
				mask |= 1 << i
				break
			}
		}
	}
	return mask
}

// normalizeSetText is the SET value MySQL stores for a text written to a
// column with members: the named members in declaration order, each once,
// spelled as declared ('hot,NEW,hot' is 'new,hot'); a part's trailing
// spaces do not count. valid is false when a part is empty or names no
// member; the value then holds the members named (MySQL's non-strict
// result).
func normalizeSetText(members []string, s string) (string, bool) {
	if s == "" {
		return "", true
	}
	if n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
		if _, isMember := setMemberIndex(members, s); !isMember {
			// A number in text names members by bits, as a number does.
			if v, ok := setValueForNumber(members, n); ok {
				return v.(string), true
			}
			return "", false
		}
	}
	valid := true
	var mask uint64
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimRight(part, " ")
		found := false
		for i, m := range members {
			if i < 64 && strings.EqualFold(m, part) {
				mask |= 1 << uint(i)
				found = true
				break
			}
		}
		if !found {
			valid = false
		}
	}
	var out []string
	for i, m := range members {
		if i < 64 && mask&(1<<uint(i)) != 0 {
			out = append(out, m)
		}
	}
	return strings.Join(out, ","), valid
}

// setMemberIndex is the position of the member named s.
func setMemberIndex(members []string, s string) (int, bool) {
	for i, m := range members {
		if strings.EqualFold(m, strings.TrimRight(s, " ")) {
			return i, true
		}
	}
	return 0, false
}

// setValueForNumber is the SET value a whole number stands for (its bits
// name the members, as MySQL writes 5 to SET('x','y','z') as 'x,z'); ok
// false when v is not such a number.
func setValueForNumber(members []string, v interface{}) (interface{}, bool) {
	if d, isDec := v.(query.Decimal); isDec {
		v = d.Float64() // a number past BIGINT: no member, 1265 (it was stored as text)
	}
	var n int64
	switch x := v.(type) {
	case int64:
		n = x
	case int:
		n = int64(x)
	case float64:
		// A fraction is dropped, as MySQL converts the number to the
		// member's index: 1.5 is the first member, 2.5 the second.
		if x < 0 || x >= 1<<62 {
			return v, false
		}
		n = int64(x)
	default:
		return v, false
	}
	if n < 0 || (len(members) < 63 && n >= int64(1)<<len(members)) {
		return v, false
	}
	var parts []string
	for i, m := range members {
		if i < 63 && n&(1<<i) != 0 {
			parts = append(parts, m)
		}
	}
	return strings.Join(parts, ","), true
}

// enumValueForNumber is the ENUM value at position v when v is a whole
// number (1-based), for writes; ok false for anything else.
func enumValueForNumber(values []string, v interface{}) (interface{}, bool) {
	if d, isDec := v.(query.Decimal); isDec {
		v = d.Float64() // a number past BIGINT: no member, 1265 (it was stored as text)
	}
	var n int64
	switch x := v.(type) {
	case int64:
		n = x
	case int:
		n = int64(x)
	case float64:
		// A fraction is dropped, as MySQL converts the number to the
		// member's index: 1.5 is the first member, 2.5 the second.
		if x < 0 || x >= 1<<62 {
			return v, false
		}
		n = int64(x)
	default:
		return v, false
	}
	if n >= 1 && n <= int64(len(values)) {
		return values[n-1], true
	}
	return v, false
}

// enumDeclaredMember is the ENUM member s names, ignoring case, as it was
// declared.
func enumDeclaredMember(values []string, s string) (string, bool) {
	for _, m := range values {
		if strings.EqualFold(m, s) {
			return m, true
		}
	}
	return "", false
}

// enumMember reports whether s is one of an ENUM's members, ignoring case
// as the implied check compares.
func enumMember(values []string, s string) bool {
	for _, m := range values {
		if strings.EqualFold(m, s) {
			return true
		}
	}
	return false
}

// daynameNumber is DAYNAME()'s value in a number context: MySQL's
// Item_func_dayname is a weekday function whose number is WEEKDAY()'s
// (Monday 0), so DAYNAME('2024-02-29') + 0 is 3 and IF(DAYNAME(d), ...)
// is false on Mondays. CAST and string contexts keep the name.
func daynameNumber(e query.Expression, v interface{}) (interface{}, bool) {
	fc, ok := e.(*query.FunctionCall)
	if !ok || !strings.EqualFold(fc.Name, "DAYNAME") {
		return nil, false
	}
	if v == nil {
		return nil, true
	}
	name, ok := v.(string)
	if !ok {
		return nil, false
	}
	for i, d := range []string{"Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"} {
		if name == d {
			return int64(i), true
		}
	}
	return nil, false
}
