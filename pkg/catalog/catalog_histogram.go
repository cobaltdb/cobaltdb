package catalog

import (
	"encoding/base64"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Histogram statistics (ANALYZE TABLE ... UPDATE|DROP HISTOGRAM): MySQL
// 8.4's singleton and equi-height histograms, kept on the table definition
// as MySQL's JSON and listed by information_schema.COLUMN_STATISTICS.
// They inform no plan here.

// histogramMaxCompareLength is MySQL's HISTOGRAM_MAX_COMPARE_LENGTH: the
// characters (bytes for binary strings) of a string value a histogram
// keeps.
const histogramMaxCompareLength = 42

// histogramKind is how a column's values enter a histogram.
type histogramKind struct {
	dataType  string // MySQL's "data-type"
	collation int64  // "collation-id"
	fold      foldKind
	binary    bool // a binary string: bytes, not characters
	scale     int  // DECIMAL digits
	float     bool // FLOAT: single precision
	// Number: the engine reads the column as its number (ENUM position,
	// SET bit mask, BIT value).
	Number bool
}

// HistogramColumn reports how a histogram reads table's column: problem
// is MySQL's message when the column takes none ("The column 'c' does not
// exist."), and number whether its values are to be read as numbers
// (col + 0: ENUM, SET, BIT).
func (c *Catalog) HistogramColumn(table, column string) (name string, number bool, problem string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, err := c.getTableLocked(table)
	if err != nil {
		return "", false, err.Error()
	}
	col := t.columnByName(column)
	if col == nil {
		return "", false, fmt.Sprintf("The column '%s' does not exist.", column)
	}
	if len(t.PrimaryKey) == 1 && strings.EqualFold(t.PrimaryKey[0], col.Name) || col.PrimaryKey && len(t.PrimaryKey) <= 1 {
		return col.Name, false, fmt.Sprintf("The column '%s' is covered by a single-part unique index.", col.Name)
	}
	for _, idx := range c.indexes {
		if idx.Unique && len(idx.Columns) == 1 && strings.EqualFold(idx.TableName, t.Name) && strings.EqualFold(idx.Columns[0], col.Name) {
			return col.Name, false, fmt.Sprintf("The column '%s' is covered by a single-part unique index.", col.Name)
		}
	}
	kind, ok := histogramKindOf(t, col)
	if !ok {
		return col.Name, false, fmt.Sprintf("The column '%s' has an unsupported data type.", col.Name)
	}
	return col.Name, kind.Number, ""
}

func (t *TableDef) columnByName(name string) *ColumnDef {
	for i := range t.Columns {
		if strings.EqualFold(t.Columns[i].Name, name) && !t.Columns[i].Hidden {
			return &t.Columns[i]
		}
	}
	return nil
}

// collationID is MySQL's id of a collation (0 when unknown).
func collationID(name string) int64 {
	for _, coll := range mysqlCollations {
		if strings.EqualFold(coll.name, name) {
			return coll.id
		}
	}
	return 0
}

func histogramKindOf(t *TableDef, col *ColumnDef) (histogramKind, bool) {
	ci := columnInfo(t, col)
	k := histogramKind{collation: 8}
	switch ci.dataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "year":
		k.dataType = "int"
		if strings.Contains(strings.ToLower(ci.columnType), "unsigned") {
			k.dataType = "uint"
		}
	case "bit":
		k.dataType, k.collation, k.Number = "int", 63, true
	case "float", "double", "real":
		k.dataType = "double"
		k.float = ci.dataType == "float"
	case "decimal", "numeric":
		k.dataType = "decimal"
		if s, ok := ci.scale.(int64); ok {
			k.scale = int(s)
		} else if s, ok := ci.scale.(int); ok {
			k.scale = s
		}
	case "date":
		k.dataType = "date"
	case "datetime", "timestamp":
		k.dataType = "datetime"
	case "time":
		k.dataType = "time"
	case "enum", "set":
		k.dataType, k.Number = ci.dataType, true
		if name, ok := ci.collation.(string); ok {
			k.collation = collationID(name)
		}
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext":
		k.dataType = "string"
		if name, ok := ci.collation.(string); ok {
			k.collation = collationID(name)
			k.fold = collationFoldKind(name)
		}
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		k.dataType, k.collation, k.binary = "string", 63, true
	default:
		return k, false // JSON, spatial
	}
	return k, true
}

// histogramValue is a distinct value of a histogram and its count.
type histogramValue struct {
	v     interface{}
	key   interface{} // what values compare by
	count int64
}

// BuildHistogram builds MySQL's histogram JSON of table's column from its
// values, read in table order (ENUM, SET and BIT columns as their
// numbers), with buckets buckets: singleton when the distinct values fit,
// else equi-height (MySQL's equi_height.cc).
func (c *Catalog) BuildHistogram(table, column string, values []interface{}, buckets int, autoUpdate bool, now time.Time) (string, error) {
	c.mu.RLock()
	t, err := c.getTableLocked(table)
	var col *ColumnDef
	if err == nil {
		col = t.columnByName(column)
	}
	var kind histogramKind
	ok := false
	if col != nil {
		kind, ok = histogramKindOf(t, col)
	}
	c.mu.RUnlock()
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("The column '%s' has an unsupported data type.", column) //nolint:staticcheck // MySQL's message
	}
	var nulls int64
	byKey := map[interface{}]*histogramValue{}
	var distinct []*histogramValue
	for _, raw := range values {
		v := kind.normalize(raw)
		if v == nil {
			nulls++
			continue
		}
		key := kind.compareKey(v)
		mk := mapKey(key)
		if hv := byKey[mk]; hv != nil {
			hv.count++ // the first value met represents its group, as MySQL's value map keeps it
			continue
		}
		hv := &histogramValue{v: v, key: key, count: 1}
		byKey[mk] = hv
		distinct = append(distinct, hv)
	}
	sort.SliceStable(distinct, func(i, j int) bool { return kind.less(distinct[i].key, distinct[j].key) })
	var nonNull int64
	for _, hv := range distinct {
		nonNull += hv.count
	}
	total := nulls + nonNull
	nullFraction := 0.0
	switch {
	case nonNull == 0 && nulls > 0:
		nullFraction = 1
	case total > 0:
		nullFraction = float64(nulls) / float64(total)
	}
	var b strings.Builder
	b.WriteString(`{"buckets": [`)
	histType := "singleton"
	if buckets >= len(distinct) {
		var cumulative int64
		for i, hv := range distinct {
			cumulative += hv.count
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("[" + kind.jsonValue(hv.v) + ", " + query.MySQLJSONDoubleText(float64(cumulative)/float64(total)) + "]")
		}
	} else {
		histType = "equi-height"
		for i, bk := range equiHeightBuckets(distinct, buckets) {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("[" + kind.jsonValue(bk.lower.v) + ", " + kind.jsonValue(bk.upper.v) + ", " +
				query.MySQLJSONDoubleText(float64(bk.cumulative)/float64(total)) + ", " + strconv.FormatInt(bk.distinct, 10) + "]")
		}
	}
	fmt.Fprintf(&b, `], "data-type": "%s", "auto-update": %t, "null-values": %s, "collation-id": %d, "last-updated": "%s", "sampling-rate": 1.0, "histogram-type": "%s", "number-of-buckets-specified": %d}`,
		kind.dataType, autoUpdate, query.MySQLJSONDoubleText(nullFraction), kind.collation,
		now.UTC().Format("2006-01-02 15:04:05.000000"), histType, buckets)
	return b.String(), nil
}

func mapKey(k interface{}) interface{} {
	switch x := k.(type) {
	case float64:
		return x
	case int64, uint64, string:
		return x
	}
	return fmt.Sprint(k)
}

// normalize turns a scanned value into the histogram's value: nil for
// NULL.
func (k histogramKind) normalize(v interface{}) interface{} {
	switch x := v.(type) {
	case nil:
		return nil
	case StringBox:
		v = x.String()
	case []byte:
		v = string(x)
	case bool:
		if x {
			return int64(1)
		}
		return int64(0)
	}
	switch k.dataType {
	case "int", "enum", "set":
		switch x := v.(type) {
		case float64:
			return int64(math.Round(x))
		case query.Decimal:
			f := x.Float64()
			return int64(math.Round(f))
		case string:
			n, _ := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
			return n
		}
	case "uint":
		switch x := v.(type) {
		case int64:
			return uint64(x)
		case float64:
			return uint64(x)
		case string:
			n, _ := strconv.ParseUint(strings.TrimSpace(x), 10, 64)
			return n
		}
	case "double":
		f := toFloatValue(v)
		if k.float {
			f = float64(float32(f))
		}
		return f
	case "decimal":
		return v
	case "string":
		s, _ := v.(string)
		if !k.binary {
			if utf8.RuneCountInString(s) > histogramMaxCompareLength {
				r := []rune(s)
				s = string(r[:histogramMaxCompareLength])
			}
		} else if len(s) > histogramMaxCompareLength {
			s = s[:histogramMaxCompareLength]
		}
		return s
	default: // temporal
		return fmt.Sprint(v)
	}
	return v
}

func toFloatValue(v interface{}) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int64:
		return float64(x)
	case uint64:
		return float64(x)
	case query.Decimal:
		return x.Float64()
	case string:
		f, _ := strconv.ParseFloat(x, 64)
		return f
	}
	return 0
}

// compareKey is what a value groups and sorts by.
func (k histogramKind) compareKey(v interface{}) interface{} {
	switch k.dataType {
	case "decimal":
		return toFloatValue(v)
	case "string":
		s := v.(string)
		if k.fold.on() {
			return k.fold.foldString(s)
		}
		return s
	case "datetime", "date":
		return padDatetimeText(v.(string))
	}
	return v
}

// padDatetimeText writes a date-time with six fractional digits.
func padDatetimeText(s string) string {
	if len(s) < len("2006-01-02 15:04:05") {
		return s // a DATE
	}
	dot := strings.IndexByte(s, '.')
	if dot < 0 {
		return s + ".000000"
	}
	if frac := len(s) - dot - 1; frac < 6 {
		return s + strings.Repeat("0", 6-frac)
	}
	return s
}

func (k histogramKind) less(a, b interface{}) bool {
	if k.dataType == "time" {
		if c, ok := CompareTimeTexts(a.(string), b.(string)); ok {
			return c < 0
		}
	}
	switch x := a.(type) {
	case string:
		return x < b.(string)
	case int64:
		return x < b.(int64)
	case uint64:
		return x < b.(uint64)
	case float64:
		return x < b.(float64)
	}
	return compareValues(a, b) < 0
}

// jsonValue writes a histogram value as MySQL's histogram JSON does.
func (k histogramKind) jsonValue(v interface{}) string {
	switch k.dataType {
	case "int", "enum", "set":
		if n, ok := v.(int64); ok {
			return strconv.FormatInt(n, 10)
		}
	case "uint":
		if n, ok := v.(uint64); ok {
			return strconv.FormatUint(n, 10)
		}
	case "double":
		return query.MySQLJSONDoubleText(v.(float64))
	case "decimal":
		var text string
		switch x := v.(type) {
		case query.Decimal:
			text, _ = query.FormatDecimalText(string(x), k.scale)
		default:
			text, _ = query.DecimalFloatText(toFloatValue(v), k.scale)
		}
		return text
	case "string":
		return `"base64:type254:` + base64.StdEncoding.EncodeToString([]byte(v.(string))) + `"`
	case "datetime":
		return `"` + padDatetimeText(fmt.Sprint(v)) + `"`
	case "time":
		s := fmt.Sprint(v)
		if !strings.Contains(s, ".") {
			s += ".000000"
		} else if frac := len(s) - strings.IndexByte(s, '.') - 1; frac < 6 {
			s += strings.Repeat("0", 6-frac)
		}
		return `"` + s + `"`
	case "date":
		return `"` + fmt.Sprint(v) + `"`
	}
	return fmt.Sprint(v)
}

// equiHeightBucket is a bucket of an equi-height histogram.
type equiHeightBucket struct {
	lower, upper *histogramValue
	cumulative   int64
	distinct     int64
}

// equiHeightBuckets is MySQL 8.4's Equi_height::build_histogram (sampling
// rate 1: a bucket's distinct values are counted exactly).
func equiHeightBuckets(values []*histogramValue, buckets int) []equiHeightBucket {
	maxValues := bucketMaxValues(values, buckets)
	var out []equiHeightBucket
	var cumulative, bucketValues, bucketDistinct int64
	remaining := len(values)
	lower := values[0]
	for i, hv := range values {
		cumulative += hv.count
		bucketValues += hv.count
		bucketDistinct++
		remaining--
		emptyLeft := buckets - len(out) - 1
		if i+1 < len(values) && remaining > emptyLeft && bucketValues+values[i+1].count <= maxValues {
			continue
		}
		out = append(out, equiHeightBucket{lower: lower, upper: hv, cumulative: cumulative, distinct: bucketDistinct})
		bucketValues, bucketDistinct = 0, 0
		if i+1 < len(values) {
			lower = values[i+1]
		}
	}
	return out
}

// bucketMaxValues is MySQL's FindBucketMaxValues: the least bucket size
// (found in at most ten halvings) the values fit max buckets with.
func bucketMaxValues(values []*histogramValue, maxBuckets int) int64 {
	var total int64
	for _, hv := range values {
		total += hv.count
	}
	if maxBuckets == 1 {
		return total
	}
	upper := 2*total/int64(maxBuckets-1) + 1
	var lower int64
	for step := 0; upper > lower+1 && step < 10; step++ {
		mid := (upper + lower) / 2
		if fitsIntoBuckets(values, mid, maxBuckets) {
			upper = mid
		} else {
			lower = mid
		}
	}
	return upper
}

func fitsIntoBuckets(values []*histogramValue, maxValues int64, maxBuckets int) bool {
	used, current := 1, int64(0)
	for _, hv := range values {
		if current > 0 && current+hv.count > maxValues {
			used++
			current = 0
		}
		current += hv.count
		if used > maxBuckets {
			return false
		}
	}
	return true
}

// SetColumnHistogram stores a column's histogram JSON (nil removes it)
// and reports whether the column had one.
func (c *Catalog) SetColumnHistogram(table, column string, histogram *string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, err := c.getTableLocked(table)
	if err != nil {
		return false, err
	}
	key := ""
	for name := range t.Histograms {
		if strings.EqualFold(name, column) {
			key = name
		}
	}
	had := key != ""
	if had {
		delete(t.Histograms, key)
	}
	if histogram != nil {
		if col := t.columnByName(column); col != nil {
			column = col.Name
		}
		if t.Histograms == nil {
			t.Histograms = map[string]string{}
		}
		t.Histograms[column] = *histogram
	}
	if len(t.Histograms) == 0 {
		t.Histograms = nil
	}
	return had, nil
}

// Keep only the affected statistic. Rolling back a column change must
// leave statistics collected for other columns alone.
type savedColumnHistogram struct {
	name, value string
}

func saveColumnHistogram(t *TableDef, column string) *savedColumnHistogram {
	for name, value := range t.Histograms {
		if strings.EqualFold(name, column) {
			return &savedColumnHistogram{name, value}
		}
	}
	return nil
}

func (h *savedColumnHistogram) restore(t *TableDef) {
	if h == nil {
		return
	}
	if t.Histograms == nil {
		t.Histograms = make(map[string]string)
	}
	t.Histograms[h.name] = h.value
}

// Persist the removal together with the definition, before the next Save.
func (c *Catalog) storeWithoutColumnHistogram(t *TableDef, column string) error {
	h := saveColumnHistogram(t, column)
	if h == nil {
		return c.storeTableDef(t)
	}
	dropColumnHistogram(t, column)
	if err := c.storeTableDef(t); err != nil {
		h.restore(t)
		return err
	}
	return nil
}

// dropColumnHistogram removes a dropped column's histogram (c.mu held).
func dropColumnHistogram(t *TableDef, column string) {
	for name := range t.Histograms {
		if strings.EqualFold(name, column) {
			delete(t.Histograms, name)
		}
	}
	if len(t.Histograms) == 0 {
		t.Histograms = nil
	}
}
