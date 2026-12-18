package catalog

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// binRowMarker prefixes the encoding of a row that contains binary values
// ([]byte or a non-UTF-8 string). JSON cannot hold arbitrary bytes, so such
// values are base64-encoded and their positions recorded in VersionedRow.Bin;
// the marker (a byte that a normal row — always starting with '{' — never
// begins with) routes decoding to decodeBinaryVersionedRow. Old data never
// starts with this byte, so the format is backward-compatible.
const binRowMarker = 0x01

// Package-level byte slices for JSON key constants — avoids per-call allocation
// of []byte(stringLiteral) inside hot-path functions.
var (
	dataKeyBytes = []byte(`"data":[`)
	createdAtKey = []byte(`"created_at":`)
	deletedAtKey = []byte(`"deleted_at":`)
)

// intBoxPool holds pre-boxed int64 interface{} values for the range -32768..32767.
// Assigning a pre-boxed interface to a []interface{} slot avoids a heap allocation
// that Go's escape analysis would otherwise force in non-inlined decode paths.
// Pool size: 65536 entries × 16 bytes = 1 MiB.
var intBoxPool [65536]interface{}

func init() {
	for i := 0; i < 65536; i++ {
		intBoxPool[i] = int64(i - 32768)
	}
}

func boxInt64(v int64) interface{} {
	idx := v + 32768
	if idx >= 0 && idx < int64(len(intBoxPool)) {
		return intBoxPool[idx]
	}
	return v
}

// parseInt64Fast parses an int64 directly from a byte slice without allocating
// a temporary string. It handles an optional leading minus sign.
func parseInt64Fast(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i++
	}
	if i == len(b) {
		return 0, false
	}
	// Accumulate in uint64 and reject values outside int64: without the
	// check a 20-digit number wrapped silently, so a REAL value of 1e20
	// stored as 100000000000000000000 decoded as 7766279631452241920. The
	// callers fall back to float64 when this reports false.
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	var u uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if u > (limit-d)/10 {
			return 0, false
		}
		u = u*10 + d
	}
	if neg {
		return int64(-u), true //nolint:gosec // u <= 1<<63; -u wraps to MinInt64 exactly.
	}
	return int64(u), true
}

// RowVersion stores temporal metadata for a row
// This enables AS OF SYSTEM TIME queries (time travel)
type RowVersion struct {
	CreatedAt int64 `json:"created_at"` // Unix timestamp when row was created
	DeletedAt int64 `json:"deleted_at"` // Unix timestamp when row was deleted (0 if not deleted)
}

// VersionedRow wraps row data with versioning metadata
type VersionedRow struct {
	Data    []interface{} `json:"data"`          // The actual row data
	Version RowVersion    `json:"version"`       // Temporal metadata
	Bin     []int         `json:"bin,omitempty"` // indices of Data that are base64-encoded binary ([]byte)
}

// versionedRowJSON is VersionedRow without its MarshalJSON.
type versionedRowJSON VersionedRow

// MarshalJSON writes whole float64 values from 2^63 up in exponent form
// (1e+19): encoding/json writes them as digits, which the row decoder reads
// as the BIGINT UNSIGNED integers such digits are. Decimals are written in
// their storage form. The fast encoder already writes both that way.
func (r VersionedRow) MarshalJSON() ([]byte, error) {
	data := r.Data
	copied := false
	for i, v := range r.Data {
		var repl interface{}
		switch x := v.(type) {
		case float64:
			if math.Abs(x) >= 1<<63 && !math.IsInf(x, 0) {
				repl = exponentFloat(x)
			}
		case query.Decimal:
			repl = json.RawMessage(x.StorageText()) // read back as a Decimal
		}
		if repl == nil {
			continue
		}
		if !copied {
			data, copied = append([]interface{}(nil), r.Data...), true
		}
		data[i] = repl
	}
	out := versionedRowJSON(r)
	out.Data = data
	return json.Marshal(out)
}

// exponentFloat marshals a float64 in its 'g' form.
type exponentFloat float64

func (f exponentFloat) MarshalJSON() ([]byte, error) {
	return strconv.AppendFloat(nil, float64(f), 'g', -1, 64), nil
}

// encodeVersionedRow encodes row values with temporal metadata.
// Uses a zero-reflection fast path for common scalar types, falling back to
// json.Marshal for edge cases (complex strings, nested objects, etc.).
func encodeVersionedRow(rowValues []interface{}, asOfTime *time.Time) ([]byte, error) {
	if err := checkRowValuesEncodable(rowValues); err != nil {
		return nil, err
	}

	createdAt := time.Now().Unix()
	if asOfTime != nil {
		createdAt = asOfTime.Unix()
	}

	if data, ok := encodeVersionedRowFast(rowValues, createdAt, nil); ok {
		return data, nil
	}

	// If any value is binary ([]byte or non-UTF-8 string), JSON cannot hold it
	// safely — base64-encode those positions and record them in Bin behind the
	// binary-row marker.
	return encodeVersionedRowFull(rowValues, RowVersion{CreatedAt: createdAt, DeletedAt: 0})
}

// restoreExactNumbers re-reads, on the slow decode path, the top-level
// numbers json.Unmarshal turned into float64 although they are exact: a
// stored Decimal or an integer past BIGINT (a BIGINT UNSIGNED).
func restoreExactNumbers(data []byte, values []interface{}) {
	if bytes.IndexByte(data, '{') != 0 {
		return
	}
	var raw struct {
		Data []json.RawMessage `json:"data"`
	}
	if json.Unmarshal(data, &raw) != nil {
		return
	}
	for i, r := range raw.Data {
		if i >= len(values) || len(r) < 16 {
			continue
		}
		if _, isFloat := values[i].(float64); !isFloat {
			continue
		}
		text := string(r)
		if query.IsStoredDecimal(text) {
			values[i] = storedDecimal(text)
		} else if u, err := strconv.ParseUint(text, 10, 64); err == nil {
			values[i] = u
		} else if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			values[i] = n
		}
	}
}

// storedDecimal reads a Decimal's storage text (query.Decimal.StorageText)
// back into its canonical form.
func storedDecimal(text string) query.Decimal {
	if strings.Contains(text, ".") {
		text = strings.TrimRight(strings.TrimRight(text, "0"), ".")
	}
	return query.Decimal(text)
}

// encodeVersionedRowFull encodes row data with an explicit version, choosing the
// binary-safe path when any value is binary. Used by re-encode paths (soft
// delete, ALTER TABLE) so a []byte / non-UTF-8 value is not corrupted by a bare
// json.Marshal (which base64s []byte and mangles invalid UTF-8 to U+FFFD).
func encodeVersionedRowFull(rowValues []interface{}, version RowVersion) ([]byte, error) {
	if rowHasBinaryValue(rowValues) {
		return encodeBinaryVersionedRow(rowValues, version)
	}
	return json.Marshal(VersionedRow{Data: rowValues, Version: version})
}

// checkRowValuesEncodable rejects values that cannot be stored and read back.
// The concrete case is a non-finite float (NaN/±Inf): the encoder renders it as
// "+Inf"/"NaN", which the JSON-based row decoder then fails to parse, leaving the
// row permanently unreadable (and undumpable). Ordinary SQL can produce these via
// arithmetic overflow (e.g. UPDATE ... SET v = v * 100 on a large REAL), so this
// rejects them at write time — mirroring the parser rejecting out-of-range float
// literals like 1e400.
func checkRowValuesEncodable(rowValues []interface{}) error {
	for i, v := range rowValues {
		switch f := v.(type) {
		case float64:
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("cannot store non-finite floating-point value (%v) in column %d", f, i)
			}
		case float32:
			if d := float64(f); math.IsNaN(d) || math.IsInf(d, 0) {
				return fmt.Errorf("cannot store non-finite floating-point value (%v) in column %d", f, i)
			}
		}
	}
	return nil
}

// rowHasBinaryValue reports whether any value cannot be represented losslessly
// as a JSON string: a []byte, or a string that is not valid UTF-8.
func rowHasBinaryValue(rowValues []interface{}) bool {
	for _, v := range rowValues {
		switch val := v.(type) {
		case []byte:
			return true
		case string:
			if !utf8.ValidString(val) {
				return true
			}
		}
	}
	return false
}

// encodeBinaryVersionedRow encodes a row containing binary values: each []byte
// or non-UTF-8 string is base64-encoded into Data and its index recorded in Bin.
// The output is prefixed with binRowMarker so decoding routes to the binary
// path (and the fast decoder, which requires a leading '{', rejects it).
func encodeBinaryVersionedRow(rowValues []interface{}, version RowVersion) ([]byte, error) {
	encoded := make([]interface{}, len(rowValues))
	var bin []int
	for i, v := range rowValues {
		switch val := v.(type) {
		case []byte:
			encoded[i] = base64.StdEncoding.EncodeToString(val)
			bin = append(bin, i)
		case string:
			if !utf8.ValidString(val) {
				encoded[i] = base64.StdEncoding.EncodeToString([]byte(val))
				bin = append(bin, i)
			} else {
				encoded[i] = val
			}
		default:
			encoded[i] = v
		}
	}
	vrow := VersionedRow{
		Data:    encoded,
		Version: version,
		Bin:     bin,
	}
	jsonData, err := json.Marshal(vrow)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(jsonData)+1)
	out = append(out, binRowMarker)
	out = append(out, jsonData...)
	return out, nil
}

// decodeBinaryVersionedRow decodes a row written by encodeBinaryVersionedRow
// (data is the JSON payload, without the leading marker byte).
func decodeBinaryVersionedRow(data []byte, numCols int) (VersionedRow, error) {
	var vrow VersionedRow
	// Decode with UseNumber so integers survive: plain json.Unmarshal turns
	// every JSON number into float64 BEFORE the restore pass below runs, and
	// an int64 above 2^53 is not representable in float64 — a stored
	// 9007199254740993 came back as 9007199254740992 with no error, silently
	// corrupting any INTEGER column of a row that also carries a BLOB. With
	// json.Number the original digit text is preserved and Int64() restores
	// the exact value (mirroring the JSON fast path, which parses integers
	// as int64 directly).
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&vrow); err != nil {
		return VersionedRow{}, err
	}
	// Match json.Unmarshal's strictness: trailing garbage after the row
	// object is a decode error, not something to silently ignore.
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return VersionedRow{}, fmt.Errorf("binary row JSON has trailing data")
	}
	binSet := make(map[int]struct{}, len(vrow.Bin))
	for _, idx := range vrow.Bin {
		binSet[idx] = struct{}{}
		if idx >= 0 && idx < len(vrow.Data) {
			if s, ok := vrow.Data[idx].(string); ok {
				if b, derr := base64.StdEncoding.DecodeString(s); derr == nil {
					vrow.Data[idx] = b
				}
			}
		}
	}
	vrow.Bin = nil
	// Restore numeric types (skip binary positions). Integers restore
	// EXACTLY from their digit text; non-integral or exponent-form numbers
	// fall back to float64, keeping the previous integral-restore heuristic
	// for values Go renders in exponent form (e.g. 1e+15 written from a
	// float64 value). Numbers NESTED inside JSON column values are
	// normalized to float64 — the type they have always had on this path
	// and on the JSON fast path — so no caller sees a new json.Number.
	for i, v := range vrow.Data {
		if _, isBin := binSet[i]; isBin {
			continue
		}
		if num, ok := v.(json.Number); ok {
			vrow.Data[i] = restoreBinaryRowNumber(num)
		} else {
			vrow.Data[i] = normalizeBinaryRowJSONValue(v)
		}
	}
	for len(vrow.Data) < numCols {
		vrow.Data = append(vrow.Data, nil)
	}
	if len(vrow.Data) > numCols {
		vrow.Data = vrow.Data[:numCols]
	}
	return vrow, nil
}

// restoreBinaryRowNumber converts a decoded json.Number into the exact Go
// value it encoded: integers of ANY magnitude restore as int64 from the
// original digit text; everything else restores as float64, with the
// pre-UseNumber integral heuristic applied so exponent-form integers
// (e.g. 1e+15 written from a float64 value) keep their historical int64
// result.
func restoreBinaryRowNumber(num json.Number) interface{} {
	if n, err := num.Int64(); err == nil {
		return n
	}
	// A BIGINT UNSIGNED past 2^63 and an exact Decimal keep their digits,
	// as on the JSON paths (restoreExactNumbers); they came back as float64
	// in a row that also held a BLOB.
	text := num.String()
	if u, err := strconv.ParseUint(text, 10, 64); err == nil {
		return u
	}
	if query.IsStoredDecimal(text) {
		return storedDecimal(text)
	}
	f, err := num.Float64()
	if err != nil {
		return num.String()
	}
	if f == float64(int64(f)) && f > -1e15 && f < 1e15 {
		return int64(f)
	}
	return f
}

// normalizeBinaryRowJSONValue converts json.Number leaves nested inside JSON
// column values (maps/slices) back to float64 — the type encoding/json has
// always produced for nested numbers on both row-decode paths — so callers
// never observe a json.Number where a float64 used to be.
func normalizeBinaryRowJSONValue(v interface{}) interface{} {
	switch t := v.(type) {
	case map[string]interface{}:
		for k, item := range t {
			t[k] = normalizeBinaryRowJSONValue(item)
		}
		return t
	case []interface{}:
		for i, item := range t {
			t[i] = normalizeBinaryRowJSONValue(item)
		}
		return t
	case json.Number:
		if f, err := t.Float64(); err == nil {
			return f
		}
		return t.String()
	default:
		return v
	}
}

// encodeVersionedRowFast manually builds the JSON {"data":[...],"version":{...}}
// for common scalar types without reflection. Appends to dst and returns the
// updated buffer. Returns (buf, false) to fall back to json.Marshal for
// unsupported types or strings that need escaping.
func encodeVersionedRowFast(rowValues []interface{}, createdAt int64, dst []byte) ([]byte, bool) {
	// Pre-size buffer: ~8 bytes per value + fixed overhead.
	need := 64 + len(rowValues)*16
	if cap(dst) == 0 {
		// A row of its own (UPDATE, DELETE tombstones) is kept until COMMIT:
		// sized for its values, it is not left at up to twice its length by
		// append's growth (a 500,000 row UPDATE held 240 MB of new rows).
		need = 64
		for _, v := range rowValues {
			switch val := v.(type) {
			case string:
				need += len(val) + 3
			case query.Decimal:
				need += 48
			default:
				need += 24
			}
		}
	}
	var buf []byte
	if cap(dst)-len(dst) >= need {
		buf = dst
	} else {
		buf = make([]byte, len(dst), len(dst)+need)
		copy(buf, dst)
	}
	buf = append(buf, `{"data":[`...)

	for i, v := range rowValues {
		if i > 0 {
			buf = append(buf, ',')
		}
		switch val := v.(type) {
		case nil:
			buf = append(buf, "null"...)
		case int:
			buf = strconv.AppendInt(buf, int64(val), 10)
		case int8:
			buf = strconv.AppendInt(buf, int64(val), 10)
		case int16:
			buf = strconv.AppendInt(buf, int64(val), 10)
		case int32:
			buf = strconv.AppendInt(buf, int64(val), 10)
		case int64:
			buf = strconv.AppendInt(buf, val, 10)
		case uint:
			buf = strconv.AppendUint(buf, uint64(val), 10)
		case uint8:
			buf = strconv.AppendUint(buf, uint64(val), 10)
		case uint16:
			buf = strconv.AppendUint(buf, uint64(val), 10)
		case uint32:
			buf = strconv.AppendUint(buf, uint64(val), 10)
		case uint64:
			buf = strconv.AppendUint(buf, val, 10)
		case query.Decimal:
			buf = append(buf, val.StorageText()...) // a JSON number with every digit
		case float64:
			// Non-finite floats (NaN/±Inf) render as "+Inf"/"NaN", which the row
			// decoder cannot parse — storing one permanently corrupts the row. Bail
			// to the slow path, where json.Marshal rejects it and the caller
			// (encodeVersionedRow) surfaces a clean error instead of writing garbage.
			if math.IsNaN(val) || math.IsInf(val, 0) {
				return buf, false
			}
			buf = strconv.AppendFloat(buf, val, 'g', -1, 64)
		case float32:
			if f := float64(val); math.IsNaN(f) || math.IsInf(f, 0) {
				return buf, false
			}
			buf = strconv.AppendFloat(buf, float64(val), 'g', -1, 32)
		case bool:
			if val {
				buf = append(buf, "true"...)
			} else {
				buf = append(buf, "false"...)
			}
		case string:
			// Fast path only for valid-UTF-8 strings without quotes/backslashes/
			// control chars. Valid multibyte UTF-8 (bytes >= 0x80) is fine to
			// write raw (it is valid JSON); only INVALID UTF-8 (binary data) must
			// take the slow binary path, where it is base64-tagged — writing it
			// raw would yield invalid JSON that json.Unmarshal corrupts to U+FFFD.
			needsEscape := false
			for j := 0; j < len(val); j++ {
				c := val[j]
				if c == '"' || c == '\\' || c < 0x20 {
					needsEscape = true
					break
				}
			}
			if needsEscape || !utf8.ValidString(val) {
				return buf, false
			}
			buf = append(buf, '"')
			buf = append(buf, val...)
			buf = append(buf, '"')
		default:
			return buf, false
		}
	}

	buf = append(buf, `],"version":{"created_at":`...)
	buf = strconv.AppendInt(buf, createdAt, 10)
	buf = append(buf, `,"deleted_at":0}}`...)
	return buf, true
}

// decodeVersionedRow decodes versioned row data.
// Uses a custom fast decoder for the known JSON format, falling back to
// json.Unmarshal for edge cases. The fast path avoids reflection and
// reduces allocations by parsing the "data" array and "version" object directly.
func decodeVersionedRow(data []byte, numCols int) (VersionedRow, error) {
	// Binary rows (containing []byte / non-UTF-8 values) are prefixed with the
	// marker and base64-encode their binary positions.
	if len(data) > 0 && data[0] == binRowMarker {
		return decodeBinaryVersionedRow(data[1:], numCols)
	}

	// Fast path: custom decoder for known format {"data":[...],"version":{...}}
	if len(data) > 2 && data[0] == '{' {
		out := make([]interface{}, numCols)
		if vrow, ok := decodeVersionedRowFast(data, numCols, out); ok {
			return vrow, nil
		}
	}

	// Slow path: generic json.Unmarshal (backward compatibility, edge cases)
	var vrow VersionedRow
	if err := json.Unmarshal(data, &vrow); err != nil {
		// Fallback: try decoding as plain row (backward compatibility)
		var plainRow []interface{}
		if err2 := json.Unmarshal(data, &plainRow); err2 != nil {
			return VersionedRow{}, err
		}
		vrow = VersionedRow{
			Data: plainRow,
			Version: RowVersion{
				CreatedAt: 0,
				DeletedAt: 0,
			},
		}
	}

	// Restore integer types lost by JSON unmarshaling
	for i, v := range vrow.Data {
		if f, ok := v.(float64); ok {
			if f == float64(int64(f)) && f > -1e15 && f < 1e15 {
				vrow.Data[i] = int64(f)
			}
		}
	}
	restoreExactNumbers(data, vrow.Data)

	// Pad row to match current column count
	for len(vrow.Data) < numCols {
		vrow.Data = append(vrow.Data, nil)
	}

	return vrow, nil
}

// decodeVisibleRow decodes a versioned row and checks visibility at the given timestamp.
// Returns the row data if visible, or (nil, false, nil) if not visible.
// This consolidates the common pattern of decodeVersionedRow + isVisibleAt into one call.
//
//lint:ignore U1000 retained for temporal query compatibility hooks.
func decodeVisibleRow(data []byte, numCols int, queryTime time.Time) ([]interface{}, bool, error) {
	vrow, err := decodeVersionedRow(data, numCols)
	if err != nil {
		return nil, false, err
	}
	if !vrow.Version.isVisibleAt(queryTime) {
		return nil, false, nil
	}
	return vrow.Data, true, nil
}

// decodeLiveRow decodes a versioned row and returns the row data if the row is
// not soft-deleted. This consolidates the very common pattern
//
//	vrow, err := decodeVersionedRow(data, len(table.Columns))
//	if err != nil { /* wrap + return */ }
//	if vrow.Version.DeletedAt > 0 { continue }
//	row := vrow.Data
//
// into a single call. The return contract is:
//
//	row != nil, ok == true  → row is live; use it
//	err != nil              → decode failed; caller decides (wrap/return/fallback)
//	row == nil, ok == false → row was soft-deleted; caller skips
//
// Pass op + tableName so the caller can wrap a decode error with context
// (e.g. "delete: failed to decode row in table foo: %w"). The current call
// sites all wrap errors with a table-scoped message, so accepting a label
// keeps the consolidation lossless.
func decodeLiveRow(data []byte, numCols int) (row []interface{}, ok bool, err error) {
	vrow, err := decodeVersionedRow(data, numCols)
	if err != nil {
		return nil, false, err
	}
	if vrow.Version.DeletedAt > 0 {
		return nil, false, nil
	}
	return vrow.Data, true, nil
}

// decodeLiveRowFull decodes a versioned row and returns both the row data and
// version metadata. Returns (row, version, ok, err) where:
//   - row is the decoded row data (nil if !ok or err)
//   - version is the RowVersion (zero value if !ok or err)
//   - ok == false means the row was soft-deleted; caller should skip
//   - err != nil means decode failed; caller should handle the error
//
// This consolidates the common pattern of decodeVersionedRow + DeletedAt check +
// vrow.Data access into a single call, eliminating the double-decode that occurred
// when callers needed both the row data and the version metadata.
func decodeLiveRowFull(data []byte, numCols int) (row []interface{}, version RowVersion, ok bool, err error) {
	vrow, err := decodeVersionedRow(data, numCols)
	if err != nil {
		return nil, RowVersion{}, false, err
	}
	if vrow.Version.DeletedAt > 0 {
		return nil, RowVersion{}, false, nil
	}
	return vrow.Data, vrow.Version, true, nil
}

// decodeVersionedRowFast is a zero-reflection decoder for VersionedRow JSON.
// It parses the known format directly using byte scanning, avoiding
// json.Unmarshal overhead (reflection, map allocation, etc.).
// Returns (row, true) on success or (zero value, false) to fall back to slow path.
func decodeVersionedRowFast(data []byte, numCols int, out []interface{}) (VersionedRow, bool) {
	vrow, _, ok := decodeVersionedRowFastEx(data, numCols, out, nil, 0)
	return vrow, ok
}

// decodeVersionedRowFastEx is an extended version of decodeVersionedRowFast that
// can store decoded strings as *string pointers into a pre-allocated string
// buffer. A pointer (8 bytes) fits directly into an interface{} slot without
// the heap allocation that Go requires when boxing a multi-word string value.
// Returns the updated stringIdx so callers can track consumption.
func decodeVersionedRowFastEx(data []byte, numCols int, out []interface{}, stringBuf []string, stringIdx int) (VersionedRow, int, bool) {
	return decodeVersionedRowColumns(data, numCols, out, stringBuf, stringIdx, nil)
}

// decodeVersionedRowColumns is decodeVersionedRowFastEx decoding only the
// columns need marks (nil: every column): the others are skipped without
// being parsed and read as NULL. A JSON document or a string with escapes
// costs a json.Unmarshal each, which a scan reading two columns of a wide
// table paid for every row (catalog_scan_columns.go).
func decodeVersionedRowColumns(data []byte, numCols int, out []interface{}, stringBuf []string, stringIdx int, need []bool) (VersionedRow, int, bool) {
	if cap(out) < numCols {
		return VersionedRow{}, stringIdx, false
	}
	// Fast path: the format is always {"data":[...],"version":{...}}
	// "data":[ starts at index 1 (after {). Unrolled check avoids slice+memcmp.
	if len(data) < 16 || data[0] != '{' || data[1] != '"' || data[2] != 'd' || data[3] != 'a' || data[4] != 't' || data[5] != 'a' || data[6] != '"' || data[7] != ':' || data[8] != '[' {
		return VersionedRow{}, stringIdx, false
	}
	pos := 9 // skip {"data":[
	// Parse the data array elements into the provided buffer.
	rowData := out[:numCols]
	colIdx := 0
	for pos < len(data) {
		// Skip whitespace
		for pos < len(data) && data[pos] <= ' ' {
			pos++
		}
		if pos >= len(data) {
			return VersionedRow{}, stringIdx, false
		}
		if data[pos] == ']' {
			pos++
			break
		}
		if colIdx >= numCols {
			return VersionedRow{}, stringIdx, false
		}
		if need != nil && (colIdx >= len(need) || !need[colIdx]) {
			next := skipJSONValue(data, pos)
			if next < 0 {
				return VersionedRow{}, stringIdx, false
			}
			rowData[colIdx] = nil
			colIdx++
			pos = next
			goto afterAppend
		}

		switch data[pos] {
		case '"':
			// String value
			pos++
			start := pos
			hasEscape := false
			for pos < len(data) {
				if data[pos] == '\\' {
					hasEscape = true
					pos += 2
					continue
				}
				if data[pos] == '"' {
					if hasEscape {
						// Has escape sequences — use json.Unmarshal for correctness
						var s string
						if err := json.Unmarshal(data[start-1:pos+1], &s); err != nil {
							return VersionedRow{}, stringIdx, false
						}
						if stringIdx < len(stringBuf) { // past it (rows appeared while scanning): a plain string
							stringBuf[stringIdx] = s
							rowData[colIdx] = StringBox{ptr: &stringBuf[stringIdx]}
							stringIdx++
						} else {
							rowData[colIdx] = s
						}
					} else {
						// safe: data is stable for the lifetime of the iterator
						if stringIdx < len(stringBuf) { // past it (rows appeared while scanning): a plain string
							stringBuf[stringIdx] = unsafe.String(&data[start], pos-start) // #nosec G103 - data is immutable during row decode and copied into the caller-owned string buffer.
							rowData[colIdx] = StringBox{ptr: &stringBuf[stringIdx]}
							stringIdx++
						} else {
							rowData[colIdx] = unsafe.String(&data[start], pos-start) // #nosec G103 - data is immutable for the decoded row lifetime.
						}
					}
					colIdx++
					pos++
					goto afterAppend
				}
				pos++
			}
			return VersionedRow{}, stringIdx, false

		case 'n':
			if pos+4 <= len(data) && data[pos] == 'n' && data[pos+1] == 'u' && data[pos+2] == 'l' && data[pos+3] == 'l' {
				rowData[colIdx] = nil
				colIdx++
				pos += 4
				goto afterAppend
			}
			return VersionedRow{}, stringIdx, false

		case 't':
			if pos+4 <= len(data) && data[pos] == 't' && data[pos+1] == 'r' && data[pos+2] == 'u' && data[pos+3] == 'e' {
				rowData[colIdx] = true
				colIdx++
				pos += 4
				goto afterAppend
			}
			return VersionedRow{}, stringIdx, false

		case 'f':
			if pos+5 <= len(data) && data[pos] == 'f' && data[pos+1] == 'a' && data[pos+2] == 'l' && data[pos+3] == 's' && data[pos+4] == 'e' {
				rowData[colIdx] = false
				colIdx++
				pos += 5
				goto afterAppend
			}
			return VersionedRow{}, stringIdx, false

		case '{', '[':
			// Nested object/array — use json.Unmarshal for this value
			newPos := skipJSONValue(data, pos)
			if newPos < 0 {
				return VersionedRow{}, stringIdx, false
			}
			var nested interface{}
			if err := json.Unmarshal(data[pos:newPos], &nested); err != nil {
				return VersionedRow{}, stringIdx, false
			}
			rowData[colIdx] = nested
			colIdx++
			pos = newPos
			goto afterAppend

		default:
			// Number — parse directly, avoiding float64 for integers
			numStart := pos
			isFloat := false
			if pos < len(data) && (data[pos] == '-' || data[pos] == '+') {
				pos++
			}
			for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
				pos++
			}
			hasExp := false
			if pos < len(data) && data[pos] == '.' {
				isFloat = true
				pos++
				for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
					pos++
				}
			}
			if pos < len(data) && (data[pos] == 'e' || data[pos] == 'E') {
				// 'g' formatting writes 1.5e+21 (a fraction, then the exponent).
				isFloat, hasExp = true, true
				pos++
				if pos < len(data) && (data[pos] == '+' || data[pos] == '-') {
					pos++
				}
				for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
					pos++
				}
			}
			text := unsafe.String(&data[numStart], pos-numStart) // #nosec G103 - temporary numeric slice is immutable during parsing.
			switch {
			case isFloat && !hasExp && query.IsStoredDecimal(text):
				// More digits than float64 holds: an exact DECIMAL.
				rowData[colIdx] = storedDecimal(text)
			case isFloat:
				fv, err := strconv.ParseFloat(text, 64)
				if err != nil {
					return VersionedRow{}, stringIdx, false
				}
				if hasExp && fv == math.Trunc(fv) && fv > -1e15 && fv < 1e15 {
					// A whole number in exponent form (4.4e+06) reads as
					// an integer, as the json.Unmarshal path this form
					// used to fall back to returned it.
					rowData[colIdx] = boxInt64(int64(fv))
				} else {
					rowData[colIdx] = fv
				}
			default:
				iv, ok := parseInt64Fast(data[numStart:pos])
				if !ok {
					// Past BIGINT: a BIGINT UNSIGNED, or an exact DECIMAL.
					if uv, err := strconv.ParseUint(text, 10, 64); err == nil {
						rowData[colIdx] = uv
					} else if query.IsStoredDecimal(text) {
						rowData[colIdx] = storedDecimal(text)
					} else {
						fv, err2 := strconv.ParseFloat(text, 64)
						if err2 != nil {
							return VersionedRow{}, stringIdx, false
						}
						rowData[colIdx] = fv
					}
				} else {
					rowData[colIdx] = boxInt64(iv)
				}
			}
			colIdx++
			goto afterAppend
		}

	afterAppend:
		// Skip whitespace + comma
		for pos < len(data) && data[pos] <= ' ' {
			pos++
		}
		if pos < len(data) && data[pos] == ',' {
			pos++
		}
	}

	// Parse version: find "created_at": and "deleted_at":
	var createdAt, deletedAt int64
	// Fast path: search for createdAtKey starting from current pos, then deletedAtKey after that.
	// The format is fixed: ...,"version":{"created_at":N,"deleted_at":M}
	if ca := bytes.Index(data[pos:], createdAtKey); ca >= 0 {
		numStart := pos + ca + len(createdAtKey)
		for numStart < len(data) && data[numStart] <= ' ' {
			numStart++
		}
		numEnd := numStart
		if numEnd < len(data) && data[numEnd] == '-' {
			numEnd++
		}
		for numEnd < len(data) && data[numEnd] >= '0' && data[numEnd] <= '9' {
			numEnd++
		}
		if v, ok := parseInt64Fast(data[numStart:numEnd]); ok {
			createdAt = v
		}
		if da := bytes.Index(data[numEnd:], deletedAtKey); da >= 0 {
			numStart = numEnd + da + len(deletedAtKey)
			for numStart < len(data) && data[numStart] <= ' ' {
				numStart++
			}
			numEnd = numStart
			if numEnd < len(data) && data[numEnd] == '-' {
				numEnd++
			}
			for numEnd < len(data) && data[numEnd] >= '0' && data[numEnd] <= '9' {
				numEnd++
			}
			if v, ok := parseInt64Fast(data[numStart:numEnd]); ok {
				deletedAt = v
			}
		}
	}

	// Pad row to match column count
	for colIdx < numCols {
		rowData[colIdx] = nil
		colIdx++
	}

	return VersionedRow{
		Data: rowData,
		Version: RowVersion{
			CreatedAt: createdAt,
			DeletedAt: deletedAt,
		},
	}, stringIdx, true
}

// extractColumnFloat64 extracts a numeric column value from raw JSON row data
// without full json.Unmarshal. The JSON format is:
//
//	{"data":[col0,col1,...],"version":{...}}
//
// Returns (value, true) if the column was found and is numeric, or (0, false) otherwise.
// This is ~10x faster than decodeVersionedRow + toFloat64Safe for single-column access.
func extractColumnFloat64(data []byte, colIdx int) (float64, bool) {
	// Find the start of "data":[ array
	pos := 0
	for pos <= len(data)-len(dataKeyBytes) {
		if data[pos] == dataKeyBytes[0] && string(data[pos:pos+len(dataKeyBytes)]) == string(dataKeyBytes) {
			pos += len(dataKeyBytes)
			goto foundArray
		}
		pos++
	}
	return 0, false

foundArray:
	// Skip to the colIdx-th element in the JSON array
	for idx := 0; idx < colIdx; idx++ {
		// Skip one JSON value (handles strings, numbers, null, nested objects/arrays)
		pos = skipJSONValue(data, pos)
		if pos < 0 || pos >= len(data) {
			return 0, false
		}
		// Skip comma
		for pos < len(data) && (data[pos] == ' ' || data[pos] == '\t' || data[pos] == '\n' || data[pos] == '\r') {
			pos++
		}
		if pos >= len(data) || data[pos] != ',' {
			return 0, false // not enough elements
		}
		pos++ // skip comma
		// Skip whitespace
		for pos < len(data) && (data[pos] == ' ' || data[pos] == '\t' || data[pos] == '\n' || data[pos] == '\r') {
			pos++
		}
	}

	// Now pos points to the start of the target value — parse it as a number
	if pos >= len(data) {
		return 0, false
	}

	// null check
	if pos+4 <= len(data) && string(data[pos:pos+4]) == "null" {
		return 0, false
	}

	// Find end of numeric value
	end := pos
	if end < len(data) && (data[end] == '-' || data[end] == '+') {
		end++
	}
	hasDigit := false
	for end < len(data) && ((data[end] >= '0' && data[end] <= '9') || data[end] == '.' || data[end] == 'e' || data[end] == 'E' || data[end] == '+' || data[end] == '-') {
		if data[end] >= '0' && data[end] <= '9' {
			hasDigit = true
		}
		end++
	}
	if !hasDigit {
		return 0, false // not a number (string or other type)
	}

	// Parse the number; an exact Decimal or an integer past BIGINT is left
	// to the caller's full decode (float64 would round it).
	text := string(data[pos:end])
	if end-pos >= 16 && (query.IsStoredDecimal(text) || !strings.ContainsAny(text, ".eE")) {
		return 0, false
	}
	val, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, false
	}
	return val, true
}

// skipJSONValue advances past one complete JSON value starting at pos.
// Returns the position after the value, or -1 on error.
func skipJSONValue(data []byte, pos int) int {
	if pos >= len(data) {
		return -1
	}
	// Skip whitespace
	for pos < len(data) && (data[pos] == ' ' || data[pos] == '\t' || data[pos] == '\n' || data[pos] == '\r') {
		pos++
	}
	if pos >= len(data) {
		return -1
	}

	switch data[pos] {
	case '"': // string
		pos++
		for pos < len(data) {
			if data[pos] == '\\' {
				pos += 2 // skip escaped char
				continue
			}
			if data[pos] == '"' {
				return pos + 1
			}
			pos++
		}
		return -1
	case '{': // object
		return skipJSONBracketed(data, pos, '{', '}')
	case '[': // array
		return skipJSONBracketed(data, pos, '[', ']')
	case 'n': // null
		if pos+4 <= len(data) && string(data[pos:pos+4]) == "null" {
			return pos + 4
		}
		return -1
	case 't': // true
		if pos+4 <= len(data) && string(data[pos:pos+4]) == "true" {
			return pos + 4
		}
		return -1
	case 'f': // false
		if pos+5 <= len(data) && string(data[pos:pos+5]) == "false" {
			return pos + 5
		}
		return -1
	default: // number
		for pos < len(data) && data[pos] != ',' && data[pos] != ']' && data[pos] != '}' && data[pos] != ' ' && data[pos] != '\n' {
			pos++
		}
		return pos
	}
}

// skipJSONBracketed skips a JSON object or array, handling nesting.
func skipJSONBracketed(data []byte, pos int, open, close byte) int {
	depth := 0
	inString := false
	for pos < len(data) {
		ch := data[pos]
		if inString {
			if ch == '\\' {
				pos += 2
				continue
			}
			if ch == '"' {
				inString = false
			}
		} else {
			if ch == '"' {
				inString = true
			} else if ch == open {
				depth++
			} else if ch == close {
				depth--
				if depth == 0 {
					return pos + 1
				}
			}
		}
		pos++
	}
	return -1
}

// isVisibleAt checks if this row version is visible at the given timestamp
// A row is visible if:
// - It was created before or at the query time
// - It was not deleted, or was deleted after the query time
func (v *RowVersion) isVisibleAt(queryTime time.Time) bool {
	queryUnix := queryTime.Unix()

	// Row was created after query time - not visible
	if v.CreatedAt > queryUnix {
		return false
	}

	// Row was deleted before or at query time - not visible
	if v.DeletedAt > 0 && v.DeletedAt <= queryUnix {
		return false
	}

	return true
}

// markDeleted marks the row as deleted at the given time
func (v *RowVersion) markDeleted(deleteTime time.Time) {
	v.DeletedAt = deleteTime.Unix()
}
