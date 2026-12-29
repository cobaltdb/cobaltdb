package catalog

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// CHECKSUM TABLE is MySQL's mysql_checksum_table (sql_table.cc): per row
// a CRC-32 of the record's null bytes, then of each column - in InnoDB's
// record format (field_ptr, pack_length bytes), or as its string for
// VARCHAR, TEXT/BLOB, JSON, spatial and BIT columns - and the table's
// checksum is the 32-bit sum of the rows' CRCs, so row order does not
// matter. A NULL column holds its DEFAULT (or the type's zero value),
// as InnoDB copies the default record's bytes for it.

type checksumKind int

const (
	ckInt checksumKind = iota
	ckFloat
	ckDouble
	ckDecimal
	ckDate
	ckDatetime
	ckTimestamp
	ckTime
	ckYear
	ckChar
	ckBinary
	ckEnum
	ckSet
	ckString // val_str: VARCHAR, VARBINARY, TEXT/BLOB, spatial
	ckJSON
	ckBit
)

type checksumColumn struct {
	kind     checksumKind
	size     int // integer bytes, CHAR/BINARY bytes, ENUM/SET bytes, BIT bytes
	fsp      int
	prec     int
	scale    int
	members  []string
	nullable bool
	def      interface{} // the default a NULL column holds; nil = zero value
}

type checksumLayout struct {
	cols      []checksumColumn
	nullBytes int
	firstBit  int // 1 without HA_OPTION_PACK_RECORD (the deleted-row bit)
	nullMask  byte
}

func newChecksumLayout(table *TableDef) *checksumLayout {
	l := &checksumLayout{cols: make([]checksumColumn, len(table.Columns))}
	pack := strings.EqualFold(table.RowFormat, "DYNAMIC")
	nullable := 0
	for i := range table.Columns {
		col := &table.Columns[i]
		c := checksumColumnFor(col)
		if c.kind == ckString || c.kind == ckJSON {
			base := strings.ToUpper(strings.TrimSpace(col.SQLType))
			// A VARCHAR packs the record unless ROW_FORMAT=FIXED; BLOB_FLAG
			// types (TEXT, BLOB, JSON, spatial) always do.
			if !strings.HasPrefix(base, "VAR") || !strings.EqualFold(table.RowFormat, "FIXED") {
				pack = true
			}
		}
		if !col.NotNull && !col.PrimaryKey {
			c.nullable = true
			nullable++
		}
		l.cols[i] = c
	}
	if !pack {
		l.firstBit = 1
	}
	bits := nullable + l.firstBit
	l.nullBytes = (bits + 7) / 8
	l.nullMask = byte((256 - int(1)<<uint(bits%8)) & 0xff)
	return l
}

func checksumColumnFor(col *ColumnDef) checksumColumn {
	sqlType := col.SQLType
	if sqlType == "" {
		switch strings.ToUpper(col.Type) {
		case "INTEGER", "INT":
			sqlType = "BIGINT"
		case "REAL", "FLOAT", "DOUBLE":
			sqlType = "DOUBLE"
		case "BOOLEAN":
			sqlType = "TINYINT"
		case "JSON":
			sqlType = "JSON"
		case "BLOB":
			sqlType = "BLOB"
		default:
			sqlType = "TEXT"
		}
	}
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	base := upper
	if i := strings.IndexAny(upper, "( "); i >= 0 {
		base = upper[:i]
	}
	lim := declaredLimitsFor(sqlType)
	c := checksumColumn{kind: ckString}
	switch base {
	case "TINYINT", "BOOL", "BOOLEAN":
		c.kind, c.size = ckInt, 1
	case "SMALLINT":
		c.kind, c.size = ckInt, 2
	case "MEDIUMINT":
		c.kind, c.size = ckInt, 3
	case "INT", "INTEGER":
		c.kind, c.size = ckInt, 4
	case "BIGINT", "SERIAL":
		c.kind, c.size = ckInt, 8
	case "FLOAT", "DOUBLE", "REAL":
		c.kind = ckDouble
		if lim.floatSingle {
			c.kind = ckFloat
		}
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		c.kind, c.prec, c.scale = ckDecimal, lim.intDigits+lim.scale, lim.scale
	case "DATE":
		c.kind = ckDate
	case "DATETIME":
		c.kind, c.fsp = ckDatetime, lim.datetimeFSP
	case "TIMESTAMP":
		c.kind, c.fsp = ckTimestamp, lim.datetimeFSP
	case "TIME":
		c.kind, c.fsp = ckTime, lim.timeFSP
	case "YEAR":
		c.kind = ckYear
	case "CHAR", "NCHAR", "CHARACTER":
		c.kind, c.size = ckChar, lim.maxChars*checksumMaxLen(col)
	case "BINARY":
		c.kind, c.size = ckBinary, lim.binaryLen
	case "ENUM":
		c.kind, c.members = ckEnum, enumValues(sqlType)
		c.size = 1
		if len(c.members) > 255 {
			c.size = 2
		}
	case "SET":
		c.kind, c.members = ckSet, setValues(sqlType)
		c.size = (len(c.members) + 7) / 8
		if c.size > 4 {
			c.size = 8
		} else if c.size == 0 {
			c.size = 1
		}
	case "JSON":
		c.kind = ckJSON
	case "BIT":
		c.kind, c.size = ckBit, (lim.bitWidth+7)/8
		if c.size == 0 {
			c.size = 1
		}
	}
	if col.Default != "" && !col.DefaultIsExpr && !strings.EqualFold(col.Default, "NULL") {
		if e, err := parseStoredExpression(col.Default, nil); err == nil {
			switch lit := e.(type) {
			case *query.StringLiteral:
				c.def = lit.Value
			case *query.NumberLiteral:
				if lit.Raw != "" {
					c.def = lit.Raw
				} else {
					c.def = lit.Value
				}
			}
		}
	}
	return c
}

// checksumMaxLen is the column character set's longest character in
// bytes (CHAR columns hold n of them, space padded).
func checksumMaxLen(col *ColumnDef) int {
	switch collationCharset(normalizeCollation(col.Collation)) {
	case "utf8mb3":
		return 3
	case "binary", "latin1", "ascii":
		return 1
	}
	return 4
}

// rowChecksum is one row's CRC.
func (l *checksumLayout) rowChecksum(row []interface{}, buf []byte) (uint32, []byte) {
	var crc uint32
	if l.nullBytes > 0 {
		buf = buf[:0]
		buf = append(buf, make([]byte, l.nullBytes)...)
		if l.firstBit == 1 {
			buf[0] |= 1
		}
		bit := l.firstBit
		for i, c := range l.cols {
			if !c.nullable {
				continue
			}
			if i >= len(row) || row[i] == nil {
				buf[bit/8] |= 1 << uint(bit%8)
			}
			bit++
		}
		buf[l.nullBytes-1] |= l.nullMask
		crc = crc32.Update(crc, crc32.IEEETable, buf)
	}
	for i, c := range l.cols {
		var v interface{}
		if i < len(row) {
			v = row[i]
		}
		if v == nil {
			v = c.def
		}
		buf = c.encode(buf[:0], v)
		crc = crc32.Update(crc, crc32.IEEETable, buf)
	}
	return crc, buf
}

func checksumText(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case StringBox:
		return x.String()
	case bool:
		if x {
			return "1"
		}
		return "0"
	}
	return valueToString(v)
}

func checksumInt(v interface{}) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case uint64:
		return int64(x)
	case float64:
		return int64(math.Round(x))
	case bool:
		if x {
			return 1
		}
		return 0
	case query.Decimal:
		if n, ok := new(big.Int).SetString(strings.SplitN(string(x), ".", 2)[0], 10); ok {
			if n.IsInt64() {
				return n.Int64()
			}
			return int64(n.Uint64())
		}
	case nil:
		return 0
	}
	s := strings.TrimSpace(checksumText(v))
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n
	}
	if n, err := strconv.ParseUint(s, 10, 64); err == nil {
		return int64(n)
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return int64(math.Round(f))
	}
	return 0
}

func checksumFloat(v interface{}) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case uint64:
		return float64(x)
	case query.Decimal:
		return x.Float64()
	case nil:
		return 0
	}
	f, _ := strconv.ParseFloat(strings.TrimSpace(checksumText(v)), 64)
	return f
}

func (c checksumColumn) encode(buf []byte, v interface{}) []byte {
	switch c.kind {
	case ckInt:
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(checksumInt(v)))
		return append(buf, b[:c.size]...)
	case ckFloat:
		return binary.LittleEndian.AppendUint32(buf, math.Float32bits(float32(checksumFloat(v))))
	case ckDouble:
		return binary.LittleEndian.AppendUint64(buf, math.Float64bits(checksumFloat(v)))
	case ckDecimal:
		return appendDecimalBinary(buf, c.decimalText(v), c.prec, c.scale)
	case ckDate:
		y, m, d, _, _, _, _ := parseChecksumDatetime(checksumText(v))
		n := uint32(d + m*32 + y*16*32)
		return append(buf, byte(n), byte(n>>8), byte(n>>16))
	case ckDatetime:
		y, mo, d, h, mi, s, us := parseChecksumDatetime(checksumText(v))
		ymd := int64((y*13+mo)<<5 | d)
		hms := int64(h<<12 | mi<<6 | s)
		intPart := ymd<<17 | hms
		buf = appendBigEndian(buf, uint64(intPart+0x8000000000), 5)
		return appendFraction(buf, int64(us), c.fsp)
	case ckTimestamp:
		text := checksumText(v)
		y, mo, d, h, mi, s, us := parseChecksumDatetime(text)
		var secs int64
		if y != 0 || mo != 0 || d != 0 {
			secs = time.Date(y, time.Month(mo), d, h, mi, s, 0, systemLocation()).Unix()
		}
		buf = appendBigEndian(buf, uint64(secs), 4)
		return appendFraction(buf, int64(us), c.fsp)
	case ckTime:
		return appendTimeBinary(buf, checksumText(v), c.fsp)
	case ckYear:
		y := checksumInt(v)
		if y > 1900 {
			y -= 1900
		} else {
			y = 0
		}
		return append(buf, byte(y))
	case ckChar:
		s := checksumText(v)
		buf = append(buf, s...)
		for n := len(s); n < c.size; n++ {
			buf = append(buf, ' ')
		}
		return buf
	case ckBinary:
		s := checksumText(v)
		buf = append(buf, s...)
		for n := len(s); n < c.size; n++ {
			buf = append(buf, 0)
		}
		return buf
	case ckEnum:
		var n uint64
		if s, ok := v.(string); ok || v == nil {
			for i, m := range c.members {
				if v != nil && m == s {
					n = uint64(i + 1)
					break
				}
			}
		} else {
			n = uint64(checksumInt(v))
		}
		return appendLittleEndian(buf, n, c.size)
	case ckSet:
		var n uint64
		if s, ok := v.(string); ok || v == nil {
			if v != nil && s != "" {
				for _, part := range strings.Split(s, ",") {
					for i, m := range c.members {
						if strings.EqualFold(m, part) {
							n |= 1 << uint(i)
						}
					}
				}
			}
		} else {
			n = uint64(checksumInt(v))
		}
		return appendLittleEndian(buf, n, c.size)
	case ckJSON:
		if v == nil {
			return append(buf, "null"...)
		}
		return append(buf, checksumText(v)...)
	case ckBit:
		var n uint64
		switch x := v.(type) {
		case string:
			for i := 0; i < len(x); i++ {
				n = n<<8 | uint64(x[i])
			}
		default:
			n = uint64(checksumInt(v))
		}
		return appendBigEndian(buf, n, c.size)
	}
	return append(buf, checksumText(v)...)
}

// decimalText is a DECIMAL value written with the column's scale.
func (c checksumColumn) decimalText(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return "0"
	case float64:
		return query.FloatAtScale(x, c.scale)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case query.Decimal:
		return x.Rat().FloatString(c.scale)
	}
	s := strings.TrimSpace(checksumText(v))
	if r, ok := new(big.Rat).SetString(s); ok {
		return r.FloatString(c.scale)
	}
	return "0"
}

var decimalDigitBytes = [10]int{0, 1, 1, 2, 2, 3, 3, 4, 4, 4}

// appendDecimalBinary is MySQL's decimal2bin: groups of nine digits in
// four big-endian bytes (a partial group in fewer), the bytes of a
// negative value inverted and the first byte's top bit flipped.
func appendDecimalBinary(buf []byte, text string, prec, scale int) []byte {
	neg := strings.HasPrefix(text, "-")
	text = strings.TrimLeft(text, "+-")
	ip, fp, _ := strings.Cut(text, ".")
	if len(fp) < scale {
		fp += strings.Repeat("0", scale-len(fp))
	}
	fp = fp[:scale]
	intg := prec - scale
	if len(ip) < intg {
		ip = strings.Repeat("0", intg-len(ip)) + ip
	}
	ip = ip[len(ip)-intg:]
	start := len(buf)
	group := func(digits string, bytes int) {
		n, _ := strconv.ParseUint(digits, 10, 64)
		buf = appendBigEndian(buf, n, bytes)
	}
	x := intg % 9
	if x > 0 {
		group(ip[:x], decimalDigitBytes[x])
	}
	for i := x; i < intg; i += 9 {
		group(ip[i:i+9], 4)
	}
	full := scale - scale%9
	for i := 0; i < full; i += 9 {
		group(fp[i:i+9], 4)
	}
	if r := scale % 9; r > 0 {
		group(fp[full:], decimalDigitBytes[r])
	}
	if len(buf) == start {
		return buf
	}
	if neg && strings.Trim(ip+fp, "0") != "" {
		for i := start; i < len(buf); i++ {
			buf[i] = ^buf[i]
		}
	}
	buf[start] ^= 0x80
	return buf
}

func appendBigEndian(buf []byte, n uint64, size int) []byte {
	for i := size - 1; i >= 0; i-- {
		buf = append(buf, byte(n>>(8*uint(i))))
	}
	return buf
}

func appendLittleEndian(buf []byte, n uint64, size int) []byte {
	for i := 0; i < size; i++ {
		buf = append(buf, byte(n>>(8*uint(i))))
	}
	return buf
}

// appendFraction writes microseconds in DATETIME2/TIME2's fraction bytes.
func appendFraction(buf []byte, us int64, fsp int) []byte {
	switch {
	case fsp <= 0:
		return buf
	case fsp <= 2:
		return append(buf, byte(us/10000))
	case fsp <= 4:
		return appendBigEndian(buf, uint64(us/100), 2)
	}
	return appendBigEndian(buf, uint64(us), 3)
}

// appendTimeBinary is my_time_packed_to_binary of a TIME text.
func appendTimeBinary(buf []byte, text string, fsp int) []byte {
	text = strings.TrimSpace(text)
	neg := strings.HasPrefix(text, "-")
	text = strings.TrimPrefix(text, "-")
	main, frac, _ := strings.Cut(text, ".")
	parts := strings.Split(main, ":")
	var h, m, s int64
	if len(parts) > 0 {
		h, _ = strconv.ParseInt(parts[0], 10, 64)
	}
	if len(parts) > 1 {
		m, _ = strconv.ParseInt(parts[1], 10, 64)
	}
	if len(parts) > 2 {
		s, _ = strconv.ParseInt(parts[2], 10, 64)
	}
	us := fractionMicros(frac)
	nr := (h<<12|m<<6|s)<<24 + us
	if neg {
		nr = -nr
	}
	intPart := nr >> 24
	fracPart := nr % (1 << 24)
	switch {
	case fsp <= 0:
		return appendBigEndian(buf, uint64(0x800000+intPart), 3)
	case fsp <= 2:
		buf = appendBigEndian(buf, uint64(0x800000+intPart), 3)
		return append(buf, byte(int8(fracPart/10000)))
	case fsp <= 4:
		buf = appendBigEndian(buf, uint64(0x800000+intPart), 3)
		return appendBigEndian(buf, uint64(fracPart/100), 2)
	}
	return appendBigEndian(buf, uint64(nr+0x800000000000), 6)
}

func fractionMicros(frac string) int64 {
	if frac == "" {
		return 0
	}
	if len(frac) > 6 {
		frac = frac[:6]
	}
	frac += strings.Repeat("0", 6-len(frac))
	n, _ := strconv.ParseInt(frac, 10, 64)
	return n
}

// parseChecksumDatetime reads a stored DATE/DATETIME text's parts.
func parseChecksumDatetime(s string) (y, mo, d, h, mi, sec, us int) {
	s = strings.TrimSpace(s)
	datePart, timePart, _ := strings.Cut(s, " ")
	if !strings.Contains(datePart, "-") && strings.Contains(datePart, "T") {
		datePart, timePart, _ = strings.Cut(s, "T")
	}
	dp := strings.Split(datePart, "-")
	atoi := func(x string) int {
		n, _ := strconv.Atoi(strings.TrimSpace(x))
		return n
	}
	if len(dp) == 3 {
		y, mo, d = atoi(dp[0]), atoi(dp[1]), atoi(dp[2])
	}
	main, frac, _ := strings.Cut(timePart, ".")
	tp := strings.Split(main, ":")
	if len(tp) == 3 {
		h, mi, sec = atoi(tp[0]), atoi(tp[1]), atoi(tp[2])
	}
	us = int(fractionMicros(frac))
	return
}
