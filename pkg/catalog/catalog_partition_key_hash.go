package catalog

import (
	"encoding/binary"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's KEY partitioning routes a row by Field::hash of its key
// columns (calculate_key_hash_value): starting from nr1 = 1, nr2 = 4,
// each column mixes its stored bytes into (nr1, nr2) through its
// collation's hash_sort, a NULL by nr1 ^= (nr1 << 1) | 1, and the row
// goes to partition uint32(nr1) % n (or the LINEAR mask's). Numbers,
// DATE and YEAR are hashed under my_charset_numeric (latin1's sort
// order, trailing 0x20 bytes skipped), DATETIME and binary strings as
// raw bytes, PAD SPACE binary collations without trailing spaces.
// Columns of other types (character collations other than the binary
// ones, DECIMAL, floats, TIMESTAMP, TIME, ...) are not hashed so: a row
// with one keeps the CRC-32 placement. Tables created before
// (PartitionInfo.KeyHash 0) keep it too, as their rows were placed so.

// keyHashVersion is the KeyHash new KEY partitionings take.
const keyHashVersion = 1

// latin1SortOrder is latin1_swedish_ci's sort order (my_charset_numeric).
var latin1SortOrder = [256]byte{
	0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
	16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
	32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47,
	48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63,
	64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79,
	80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95,
	96, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79,
	80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 123, 124, 125, 126, 127,
	128, 129, 130, 131, 132, 133, 134, 135, 136, 137, 138, 139, 140, 141, 142, 143,
	144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154, 155, 156, 157, 158, 159,
	160, 161, 162, 163, 164, 165, 166, 167, 168, 169, 170, 171, 172, 173, 174, 175,
	176, 177, 178, 179, 180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191,
	65, 65, 65, 65, 92, 91, 92, 67, 69, 69, 69, 69, 73, 73, 73, 73,
	68, 78, 79, 79, 79, 79, 93, 215, 216, 85, 85, 85, 89, 89, 222, 223,
	65, 65, 65, 65, 92, 91, 92, 67, 69, 69, 69, 69, 73, 73, 73, 73,
	68, 78, 79, 79, 79, 79, 93, 247, 216, 85, 85, 85, 89, 89, 222, 255,
}

// keyHashMix is MySQL's hash_sort step over data: my_hash_sort_simple
// (sorted, trimmed) or my_hash_sort_bin / my_hash_sort_mb_bin.
func keyHashMix(nr1, nr2 uint64, data []byte, sorted, trim bool) (uint64, uint64) {
	if trim {
		for len(data) > 0 && data[len(data)-1] == 0x20 {
			data = data[:len(data)-1]
		}
	}
	for _, b := range data {
		v := uint64(b)
		if sorted {
			v = uint64(latin1SortOrder[b])
		}
		nr1 ^= (((nr1 & 63) + nr2) * v) + (nr1 << 8)
		nr2 += 3
	}
	return nr1, nr2
}

// keyPartitionColumns are the columns KEY partitioning hashes: the
// listed ones, or the primary key's for KEY ().
func (t *TableDef) keyPartitionColumns() []string {
	switch {
	case len(t.Partition.Columns) > 1:
		return t.Partition.Columns
	case t.Partition.Column != "":
		return []string{t.Partition.Column}
	}
	return t.PrimaryKey
}

// mysqlKeyHash is the hash MySQL's KEY partitioning gives the values of
// the key columns; ok is false when a column's type or value is not
// hashed as MySQL does.
func (t *TableDef) mysqlKeyHash(values []interface{}) (uint32, bool) {
	cols := t.keyPartitionColumns()
	if len(cols) != len(values) {
		return 0, false
	}
	nr1, nr2 := uint64(1), uint64(4)
	for i, name := range cols {
		col := columnByName(t, name)
		if col == nil {
			return 0, false
		}
		if values[i] == nil {
			nr1 ^= (nr1 << 1) | 1
			continue
		}
		data, sorted, trim, ok := keyHashBytes(col, values[i])
		if !ok {
			return 0, false
		}
		if t.Partition.Algorithm == 1 && sorted {
			// ALGORITHM=1 (MySQL 5.1's) hashed numbers and dates with
			// my_hash_sort_bin.
			sorted, trim = false, false
		}
		nr1, nr2 = keyHashMix(nr1, nr2, data, sorted, trim)
	}
	return uint32(nr1), true
}

// keyHashBytes is a value as MySQL stores it in the column, and how its
// collation hashes it.
func keyHashBytes(col *ColumnDef, v interface{}) (data []byte, sorted, trim, ok bool) {
	d, declared := mysqlDeclaredColumnType(col.SQLType)
	if !declared {
		return nil, false, false, false
	}
	integer := func(size int) ([]byte, bool, bool, bool) {
		var u uint64
		switch x := v.(type) {
		case uint64:
			u = x
		default:
			n, ok := exactIntegerValue(v)
			if !ok {
				return nil, false, false, false
			}
			u = uint64(n)
		}
		buf := make([]byte, 8)
		binary.LittleEndian.PutUint64(buf, u)
		return buf[:size], true, true, true
	}
	switch d.dataType {
	case "tinyint", "bool", "boolean":
		return integer(1)
	case "smallint":
		return integer(2)
	case "mediumint":
		return integer(3)
	case "int", "integer":
		return integer(4)
	case "bigint":
		return integer(8)
	case "year":
		n, ok := exactIntegerValue(v)
		if s, isText := v.(string); isText {
			n64, err := strconv.ParseInt(s, 10, 64)
			n, ok = n64, err == nil
		}
		if !ok || (n != 0 && (n < 1901 || n > 2155)) {
			return nil, false, false, false
		}
		if n != 0 {
			n -= 1900
		}
		return []byte{byte(n)}, true, true, true
	case "date":
		y, m, day, ok := keyHashDate(v)
		if !ok {
			return nil, false, false, false
		}
		n := uint32((y*16+m)*32 + day)
		return []byte{byte(n), byte(n >> 8), byte(n >> 16)}, true, true, true
	case "datetime":
		fsp := 0
		if p, isInt := d.datetimePrecision.(int64); isInt {
			fsp = int(p)
		}
		b, ok := keyHashDatetime(v, fsp)
		return b, false, false, ok
	case "char", "varchar":
		s, isText := keyHashText(v)
		if !isText {
			return nil, false, false, false
		}
		switch strings.ToLower(col.Collation) {
		case "", "utf8mb4_bin", "utf8mb3_bin", "utf8_bin":
			return []byte(s), false, true, true
		}
		return nil, false, false, false
	case "binary", "varbinary":
		s, isText := keyHashText(v)
		if !isText {
			return nil, false, false, false
		}
		return []byte(s), false, false, true
	}
	return nil, false, false, false
}

// keyHashText is a string value's bytes.
func keyHashText(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case StringBox:
		return x.String(), true
	}
	return "", false
}

// keyHashDate reads a stored DATE ('2024-02-29', zero parts allowed).
func keyHashDate(v interface{}) (y, m, d int, ok bool) {
	s, isText := keyHashText(v)
	if !isText || len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return 0, 0, 0, false
	}
	var err error
	if y, err = strconv.Atoi(s[:4]); err != nil {
		return 0, 0, 0, false
	}
	if m, err = strconv.Atoi(s[5:7]); err != nil {
		return 0, 0, 0, false
	}
	if d, err = strconv.Atoi(s[8:10]); err != nil {
		return 0, 0, 0, false
	}
	return y, m, d, true
}

// keyHashDatetime is a stored DATETIME(fsp) in MySQL's binary form
// (my_datetime_packed_to_binary).
func keyHashDatetime(v interface{}, fsp int) ([]byte, bool) {
	s, isText := keyHashText(v)
	if !isText || len(s) < 19 || s[10] != ' ' || s[13] != ':' || s[16] != ':' {
		return nil, false
	}
	y, mo, d, ok := keyHashDate(s[:10])
	if !ok {
		return nil, false
	}
	var parts [3]int
	for i, at := range []int{11, 14, 17} {
		n, err := strconv.Atoi(s[at : at+2])
		if err != nil {
			return nil, false
		}
		parts[i] = n
	}
	frac := 0
	if len(s) > 19 {
		if s[19] != '.' || len(s) > 26 {
			return nil, false
		}
		digits := s[20:]
		for len(digits) < 6 {
			digits += "0"
		}
		n, err := strconv.Atoi(digits)
		if err != nil {
			return nil, false
		}
		frac = n
	}
	ymd := int64((y*13+mo)<<5 | d)
	hms := int64(parts[0]<<12 | parts[1]<<6 | parts[2])
	intPart := uint64(ymd<<17|hms) + 0x8000000000
	out := []byte{byte(intPart >> 32), byte(intPart >> 24), byte(intPart >> 16), byte(intPart >> 8), byte(intPart)}
	switch fsp {
	case 1, 2:
		out = append(out, byte(frac/10000))
	case 3, 4:
		n := frac / 100
		out = append(out, byte(n>>8), byte(n))
	case 5, 6:
		out = append(out, byte(frac>>16), byte(frac>>8), byte(frac))
	}
	return out, true
}

// keyHashPrunable reports whether a constant compared with the KEY
// column hashes as the equal stored values do: it is hashed as MySQL
// does and already in the column's stored form (an integer for an
// integer column, canonical date text, ...). Otherwise the comparison
// prunes nothing.
func keyHashPrunable(table *TableDef, colName string, val interface{}) bool {
	col := columnByName(table, colName)
	if col == nil {
		return false
	}
	data, _, _, ok := keyHashBytes(col, val)
	if !ok {
		return false
	}
	d, _ := mysqlDeclaredColumnType(col.SQLType)
	switch d.dataType {
	case "date":
		s, _ := keyHashText(val)
		return len(s) == 10
	case "datetime":
		// The stored text has exactly the column's fractional digits.
		s, _ := keyHashText(val)
		fsp := 0
		if p, isInt := d.datetimePrecision.(int64); isInt {
			fsp = int(p)
		}
		want := 19
		if fsp > 0 {
			want += 1 + fsp
		}
		return len(s) == want
	case "year":
		_, isInt := val.(int64)
		return isInt && len(data) == 1
	}
	return true
}

// partitionTupleColumns are the columns whose tuple of values routes a
// row: several COLUMNS / KEY columns, or KEY () over a primary key of
// several columns (KeyHash tables; older ones routed by its first). nil
// when one value routes it.
func (t *TableDef) partitionTupleColumns() []string {
	info := t.Partition
	switch {
	case info == nil || info.Expr != "":
		return nil
	case len(info.Columns) > 1:
		return info.Columns
	case info.Type == query.PartitionTypeKey && info.Column == "" && info.KeyHash > 0 && len(t.PrimaryKey) > 1:
		return t.PrimaryKey
	}
	return nil
}
