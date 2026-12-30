package fdw

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var (
	csvLstat    = os.Lstat
	csvOpenFile = os.Open
	csvFileStat = func(file *os.File) (os.FileInfo, error) { return file.Stat() }
	csvSameFile = os.SameFile
)

const (
	defaultCSVMaxRows       = 1_000_000
	defaultCSVMaxBytes      = 256 << 20 // 256 MiB
	defaultCSVMaxFieldBytes = 1 << 20   // 1 MiB
	defaultCSVMaxColumns    = 4096
)

// ErrCSVPathNotAllowed is returned when a restricted csv wrapper is asked to
// read a file outside its allowed directories.
var ErrCSVPathNotAllowed = errors.New("csv FDW file is outside the allowed directories")

// CSVWrapper is a ForeignDataWrapper that reads data from CSV files.
//
// The zero value reads any path its caller names; use it only when the caller
// controls the path. Wrappers reachable from SQL must come from
// NewRestrictedCSVWrapper, since CREATE FOREIGN TABLE otherwise lets any SQL
// client read arbitrary files the process can read.
type CSVWrapper struct {
	restricted    bool
	allowedDirs   []string
	file          *os.File
	maxRows       int
	maxBytes      int64
	maxFieldBytes int
	maxColumns    int
}

type csvCursor struct {
	closed        bool
	file          *os.File
	reader        *csv.Reader
	maxRows       int
	maxFieldBytes int
	maxColumns    int
	returned      int
	pending       []interface{}
	projection    []int
	predicates    []csvPredicate
}

type csvByteLimitReader struct {
	reader    io.Reader
	remaining int64
	limit     int64
}

func (r *csvByteLimitReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining == 0 {
		var probe [1]byte
		n, err := r.reader.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("csv FDW file exceeds max_bytes: max_bytes=%d", r.limit)
		}
		return 0, err
	}
	if int64(len(p)) > r.remaining {
		p = p[:int(r.remaining)]
	}
	n, err := r.reader.Read(p)
	r.remaining -= int64(n)
	return n, err
}

type csvPredicate struct {
	index    int
	operator string
	value    interface{}
}

// NewRestrictedCSVWrapper returns a csv wrapper that only opens files inside
// one of allowedDirs (after resolving symlinks). With no allowed directories
// every open is refused, mirroring MySQL's secure_file_priv.
func NewRestrictedCSVWrapper(allowedDirs []string) *CSVWrapper {
	return &CSVWrapper{restricted: true, allowedDirs: append([]string(nil), allowedDirs...)}
}

// Name returns the FDW identifier.
func (c *CSVWrapper) Name() string {
	return "csv"
}

// Open opens the CSV file specified in options["file"].
func (c *CSVWrapper) Open(options map[string]string) error {
	path, ok := options["file"]
	if !ok {
		return fmt.Errorf("csv FDW requires 'file' option")
	}
	path, err := cleanCSVPath(path)
	if err != nil {
		return err
	}
	if c.restricted {
		if err := checkCSVPathAllowed(path, c.allowedDirs); err != nil {
			return err
		}
	}
	maxRows, err := parsePositiveIntOption(options, "max_rows", defaultCSVMaxRows)
	if err != nil {
		return err
	}
	maxBytes, err := parsePositiveInt64Option(options, "max_bytes", defaultCSVMaxBytes)
	if err != nil {
		return err
	}
	maxFieldBytes, err := parsePositiveIntOption(options, "max_field_bytes", defaultCSVMaxFieldBytes)
	if err != nil {
		return err
	}
	maxColumns, err := parsePositiveIntOption(options, "max_columns", defaultCSVMaxColumns)
	if err != nil {
		return err
	}
	f, err := openCSVRegularFile(path, maxBytes)
	if err != nil {
		return err
	}
	if c.file != nil {
		if err := c.Close(); err != nil {
			_ = f.Close()
			return err
		}
	}
	c.file = f
	c.maxRows = maxRows
	c.maxBytes = maxBytes
	c.maxFieldBytes = maxFieldBytes
	c.maxColumns = maxColumns
	return nil
}

func (c *CSVWrapper) OpenScan(table string, options ScanOptions) (RowCursor, error) {
	if c.file == nil {
		return nil, fmt.Errorf("csv FDW not opened")
	}
	path := c.file.Name()
	// Re-verify allowedDirs before reopening to close any Open->OpenScan
	// parent-directory symlink swap (TOCTOU) window.
	if c.restricted {
		if err := checkCSVPathAllowed(path, c.allowedDirs); err != nil {
			return nil, err
		}
	}
	f, err := openCSVRegularFile(path, c.maxBytes)
	if err != nil {
		return nil, err
	}

	var src io.Reader = f
	if c.maxBytes > 0 {
		src = &csvByteLimitReader{reader: f, remaining: c.maxBytes, limit: c.maxBytes}
	}
	reader := csv.NewReader(src)
	first, err := reader.Read()
	if err == io.EOF {
		return &csvCursor{file: f, reader: reader, maxRows: c.maxRows}, nil
	}
	if err != nil {
		err = errors.Join(err, f.Close())
		return nil, err
	}
	if err := validateCSVRecord(first, c.maxColumns, c.maxFieldBytes); err != nil {
		err = errors.Join(err, f.Close())
		return nil, err
	}

	cursor := &csvCursor{
		file:          f,
		reader:        reader,
		maxRows:       c.maxRows,
		maxFieldBytes: c.maxFieldBytes,
		maxColumns:    c.maxColumns,
	}
	if !looksLikeHeader(first) {
		cursor.pending = csvRecordToRow(first)
		return cursor, nil
	}

	cursor.projection = csvProjection(first, options.Columns)
	cursor.predicates = csvPredicates(first, options.Predicates)
	return cursor, nil
}

// Scan reads CSV rows with bounded materialization.
// The returned rows contain string values; the query engine handles type coercion.
func (c *CSVWrapper) Scan(table string, columns []string) ([][]interface{}, error) {
	cursor, err := c.OpenScan(table, ScanOptions{Columns: columns})
	if err != nil {
		return nil, err
	}
	defer cursor.Close()

	var rows [][]interface{}
	for {
		row, err := cursor.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (c *csvCursor) Next() ([]interface{}, error) {
	if c.closed {
		return nil, io.EOF
	}
	if c.pending != nil {
		if c.maxRows > 0 && c.returned >= c.maxRows {
			return nil, fmt.Errorf("csv FDW row limit exceeded: max_rows=%d", c.maxRows)
		}
		row := c.pending
		c.pending = nil
		c.returned++
		return projectCSVRow(row, c.projection), nil
	}
	for {
		record, err := c.reader.Read()
		if err == io.EOF {
			return nil, io.EOF
		}
		if err != nil {
			return nil, err
		}
		if err := validateCSVRecord(record, c.maxColumns, c.maxFieldBytes); err != nil {
			return nil, err
		}
		row := csvRecordToRow(record)
		if !matchesCSVPredicates(row, c.predicates) {
			continue
		}
		if c.maxRows > 0 && c.returned >= c.maxRows {
			return nil, fmt.Errorf("csv FDW row limit exceeded: max_rows=%d", c.maxRows)
		}
		c.returned++
		return projectCSVRow(row, c.projection), nil
	}
}

func (c *csvCursor) Close() error {
	c.closed = true
	if c.file == nil {
		return nil
	}
	err := c.file.Close()
	c.file = nil
	return err
}

// Close closes the CSV file handle.
func (c *CSVWrapper) Close() error {
	if c.file != nil {
		err := c.file.Close()
		c.file = nil
		return err
	}
	return nil
}

func cleanCSVPath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("csv file path cannot be empty")
	}
	return filepath.Clean(path), nil
}

// checkCSVPathAllowed reports whether path lies inside one of allowedDirs.
// Directory symlinks are resolved on both sides so a link cannot escape the
// allowed tree; a symlink as the final component is refused at open time.
func checkCSVPathAllowed(path string, allowedDirs []string) error {
	if len(allowedDirs) == 0 {
		return fmt.Errorf("%w: csv FDW file access is disabled (no allowed directories configured)", ErrCSVPathNotAllowed)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("csv FDW: resolve path: %w", err)
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return fmt.Errorf("csv FDW: resolve directory: %w", err)
	}
	for _, dir := range allowedDirs {
		if strings.TrimSpace(dir) == "" {
			continue
		}
		absDir, err := filepath.Abs(dir)
		if err != nil {
			continue
		}
		root, err := filepath.EvalSymlinks(absDir)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(root, parent)
		if err != nil {
			continue
		}
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return nil
		}
	}
	return fmt.Errorf("%w: %s", ErrCSVPathNotAllowed, path)
}

func openCSVRegularFile(path string, maxBytes int64) (*os.File, error) {
	info, err := csvLstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("csv FDW file must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("csv FDW file must be a regular file: %s", path)
	}
	if maxBytes > 0 && info.Size() > maxBytes {
		return nil, fmt.Errorf("csv FDW file exceeds max_bytes: size=%d max_bytes=%d", info.Size(), maxBytes)
	}

	f, err := csvOpenFile(path) // #nosec G304 - CSV FDW file is an explicit table option and is validated before use.
	if err != nil {
		return nil, err
	}
	openedInfo, err := csvFileStat(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("csv FDW file must be a regular file: %s", path)
	}
	if !csvSameFile(info, openedInfo) {
		_ = f.Close()
		return nil, fmt.Errorf("csv FDW file changed while opening: %s", path)
	}
	if maxBytes > 0 && openedInfo.Size() > maxBytes {
		_ = f.Close()
		return nil, fmt.Errorf("csv FDW file exceeds max_bytes: size=%d max_bytes=%d", openedInfo.Size(), maxBytes)
	}
	return f, nil
}

func looksLikeHeader(record []string) bool {
	for _, cell := range record {
		if _, err := strconv.ParseFloat(cell, 64); err != nil {
			return true
		}
	}
	return false
}

func csvRecordToRow(record []string) []interface{} {
	row := make([]interface{}, len(record))
	for j, cell := range record {
		row[j] = cell
	}
	return row
}

func validateCSVRecord(record []string, maxColumns, maxFieldBytes int) error {
	if maxColumns > 0 && len(record) > maxColumns {
		return fmt.Errorf("csv FDW column limit exceeded: columns=%d max_columns=%d", len(record), maxColumns)
	}
	if maxFieldBytes > 0 {
		for i, field := range record {
			if len(field) > maxFieldBytes {
				return fmt.Errorf("csv FDW field exceeds max_field_bytes: column=%d size=%d max_field_bytes=%d", i, len(field), maxFieldBytes)
			}
		}
	}
	return nil
}

func csvHeaderIndexes(header []string) map[string]int {
	indexes := make(map[string]int, len(header))
	for i, name := range header {
		indexes[name] = i
	}
	for i, name := range header {
		folded := strings.ToLower(name)
		if _, exists := indexes[folded]; !exists {
			indexes[folded] = i
		}
	}
	return indexes
}

func csvProjection(header []string, columns []string) []int {
	if len(columns) == 0 {
		return nil
	}
	indexByName := csvHeaderIndexes(header)
	projection := make([]int, 0, len(columns))
	for _, col := range columns {
		idx, ok := indexByName[col]
		if !ok {
			idx, ok = indexByName[strings.ToLower(col)]
		}
		if !ok {
			// The column is absent from the header. Record -1 (projectCSVRow
			// renders it as NULL) instead of abandoning the whole projection.
			// Returning nil here means "no projection", so the cursor would
			// yield the full header-ordered row — but the catalog re-expands
			// every streamed row POSITIONALLY against ScanOptions.Columns
			// (expandFDWProjectedRow), so the surviving columns would be
			// mapped by the wrong offsets and one column's value would be
			// reported under another's name.
			projection = append(projection, -1)
			continue
		}
		projection = append(projection, idx)
	}
	if len(projection) == len(header) {
		for i, idx := range projection {
			if idx != i {
				return projection
			}
		}
		return nil
	}
	return projection
}

func projectCSVRow(row []interface{}, projection []int) []interface{} {
	if len(projection) == 0 {
		return row
	}
	projected := make([]interface{}, 0, len(projection))
	for _, idx := range projection {
		if idx >= 0 && idx < len(row) {
			projected = append(projected, row[idx])
		} else {
			projected = append(projected, nil)
		}
	}
	return projected
}

func csvPredicates(header []string, predicates []Predicate) []csvPredicate {
	if len(predicates) == 0 {
		return nil
	}
	indexByName := csvHeaderIndexes(header)
	result := make([]csvPredicate, 0, len(predicates))
	for _, predicate := range predicates {
		idx, ok := indexByName[predicate.Column]
		if !ok {
			idx, ok = indexByName[strings.ToLower(predicate.Column)]
		}
		if !ok {
			continue
		}
		result = append(result, csvPredicate{
			index:    idx,
			operator: predicate.Operator,
			value:    predicate.Value,
		})
	}
	return result
}

func matchesCSVPredicates(row []interface{}, predicates []csvPredicate) bool {
	for _, predicate := range predicates {
		if predicate.index < 0 || predicate.index >= len(row) {
			continue
		}
		if !matchesCSVPredicate(row[predicate.index], predicate) {
			return false
		}
	}
	return true
}

func matchesCSVPredicate(cell interface{}, predicate csvPredicate) bool {
	left := fmt.Sprint(cell)
	if predicate.value == nil {
		switch predicate.operator {
		case "=":
			return left == ""
		case "!=":
			return left != ""
		default:
			return true
		}
	}
	right := fmt.Sprint(predicate.value)
	// Match the engine's boolean storage/comparison representation.
	if boolean, ok := predicate.value.(bool); ok {
		right = "0"
		if boolean {
			right = "1"
		}
	}
	// CSV cells are strings: string parameters must retain TEXT semantics.
	// Defer ordering to the engine rather than dropping rows numerically.
	if _, ok := predicate.value.(string); ok {
		switch predicate.operator {
		case "=":
			return left == right
		case "!=":
			return left != right
		default:
			return true
		}
	}
	// Numeric-aware comparison: the engine materializes CSV cells as raw strings
	// and re-applies WHERE with numeric coercion, so a cell "30.50" numerically
	// equals 30.5. Compare numerically whenever BOTH sides parse as numbers;
	// otherwise fall back to exact string comparison (matching the engine's
	// case-sensitive string equality). Comparing "30.50" == "30.5" as strings
	// silently dropped rows the engine would have matched.
	leftNum, leftErr := strconv.ParseFloat(strings.TrimSpace(left), 64)
	rightNum, rightErr := strconv.ParseFloat(strings.TrimSpace(right), 64)
	if leftErr != nil || rightErr != nil || math.IsNaN(leftNum) || math.IsInf(leftNum, 0) || math.IsNaN(rightNum) || math.IsInf(rightNum, 0) {
		// The engine may accept a numeric prefix or coerce nonnumeric text.
		// Keep uncertain candidates for its complete predicate evaluation.
		return true
	}

	switch predicate.operator {
	case "=":
		return leftNum == rightNum
	case "!=":
		return leftNum != rightNum
	case "<":
		return leftNum < rightNum
	case ">":
		return leftNum > rightNum
	case "<=":
		return leftNum <= rightNum
	case ">=":
		return leftNum >= rightNum
	default:
		return true
	}
}

func parsePositiveIntOption(options map[string]string, name string, defaultValue int) (int, error) {
	value, ok := options[name]
	if !ok || strings.TrimSpace(value) == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("csv FDW option %s must be a non-negative integer", name)
	}
	return parsed, nil
}

func parsePositiveInt64Option(options map[string]string, name string, defaultValue int64) (int64, error) {
	value, ok := options[name]
	if !ok || strings.TrimSpace(value) == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("csv FDW option %s must be a non-negative integer", name)
	}
	return parsed, nil
}
