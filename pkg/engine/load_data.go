package engine

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// LOAD DATA [LOCAL] INFILE. The file's content comes from the client with
// LOCAL over the MySQL protocol (the server asks for it, WithLoadDataContent
// hands it to the engine), from the local file system for LOCAL through the
// embedded API (client and server are one process), and otherwise from a
// server file inside Options.Security.FDWAllowedDirs (MySQL's
// secure_file_priv; none configured refuses it, 1290). The rows are parsed
// as MySQL reads them (field and line terminators, enclosing and escape
// characters, \N for NULL, IGNORE n LINES, a column list with @variables
// and SET) and inserted through ordinary INSERT statements of
// loadDataBatchRows rows, so constraints, defaults, triggers and indexes
// apply; on a database with a WAL they run in the statement's implicit
// transaction (or the session's), so a failing row loads nothing. With
// LOCAL, as in MySQL, duplicate keys skip the row (IGNORE) unless REPLACE.

const loadDataBatchRows = 1000

// loadDataReadChunk is how much input the parser reads at a time: the
// content streams through a window of about this size (a file used to be
// read whole, and capped at 1 GiB).
var loadDataReadChunk = 1 << 20 // a variable for tests

type loadDataContentKey struct{}

// WithLoadDataContent attaches the content a client sent for LOAD DATA
// LOCAL INFILE to ctx.
func WithLoadDataContent(ctx context.Context, data []byte) context.Context {
	return WithLoadDataReader(ctx, bytes.NewReader(data))
}

// WithLoadDataReader attaches the content of a LOAD DATA LOCAL INFILE as
// it arrives from the client (the MySQL protocol pipes its packets).
func WithLoadDataReader(ctx context.Context, r io.Reader) context.Context {
	return context.WithValue(ctx, loadDataContentKey{}, r)
}

// errLoadDataFilePriv is MySQL's 1290 for a server file outside the
// allowed directories.
var errLoadDataFilePriv = fmt.Errorf("The MySQL server is running with the --secure-file-priv option so it cannot execute this statement") //nolint:staticcheck // MySQL's message (1290)

func (db *DB) loadDataContent(ctx context.Context, s *query.LoadDataStmt) (io.Reader, func(), error) {
	if r, ok := ctx.Value(loadDataContentKey{}).(io.Reader); ok {
		return r, func() {}, nil
	}
	if s.Local {
		if sessionFrom(ctx) != nil {
			// A protocol session reads LOCAL files from the client only.
			return nil, nil, fmt.Errorf("LOAD DATA LOCAL INFILE: the client did not send the file")
		}
		return openLoadDataFile(s.File)
	}
	path, err := db.allowedServerFile(s.File)
	if err != nil {
		return nil, nil, err
	}
	return openLoadDataFile(path)
}

// allowedServerFile is file's absolute path when it lies inside one of
// Options.Security.FDWAllowedDirs (MySQL's secure_file_priv), symbolic
// links resolved (for a file that does not exist yet, its directory's);
// otherwise MySQL's 1290.
func (db *DB) allowedServerFile(file string) (string, error) {
	path, err := filepath.Abs(file)
	if err != nil {
		return "", errLoadDataFilePriv
	}
	inside := func(base, p string) bool {
		rel, err := filepath.Rel(base, p)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	for _, dir := range db.options.Security.FDWAllowedDirs {
		base, err := filepath.Abs(dir)
		if err != nil || !inside(base, path) {
			continue
		}
		if resolvedBase, err := filepath.EvalSymlinks(base); err == nil {
			base = resolvedBase
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			// A new file: its directory must resolve inside.
			parent, perr := filepath.EvalSymlinks(filepath.Dir(path))
			if perr != nil {
				return "", errLoadDataFilePriv
			}
			resolved = filepath.Join(parent, filepath.Base(path))
		}
		if !inside(base, resolved) {
			return "", errLoadDataFilePriv
		}
		return resolved, nil
	}
	return "", errLoadDataFilePriv
}

func openLoadDataFile(path string) (io.Reader, func(), error) {
	f, err := os.Open(path) //nolint:gosec // path checked against the allowed directories or chosen by the embedding process
	if err != nil {
		return nil, nil, fmt.Errorf("File '%s' not found", path) //nolint:staticcheck // MySQL's message (29)
	}
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("File '%s' not found", path) //nolint:staticcheck // MySQL's message (29)
	}
	return f, func() { _ = f.Close() }, nil
}

// executeLoadData runs LOAD DATA; RowsAffected counts the rows loaded.
func (db *DB) executeLoadData(ctx context.Context, s *query.LoadDataStmt) (Result, error) {
	if db.replicationMasterManager() != nil {
		return Result{}, fmt.Errorf("LOAD DATA is not replicated; load the rows with INSERT on a replication master")
	}
	table, err := db.catalog.GetTable(s.Table)
	if err != nil {
		return Result{}, err
	}
	src, closeSrc, err := db.loadDataContent(ctx, s)
	if err != nil {
		return Result{}, err
	}
	defer closeSrc()
	targets := s.Columns
	if len(targets) == 0 {
		for _, col := range table.Columns {
			if !col.Invisible {
				targets = append(targets, col.Name)
			}
		}
	}
	var columns []string // inserted columns: targets that are not @vars, then SET columns
	fieldCol := make([]int, len(targets))
	for i, t := range targets {
		fieldCol[i] = -1
		if !strings.HasPrefix(t, "@") {
			fieldCol[i] = len(columns)
			columns = append(columns, t)
		}
	}
	setCol := make([]int, len(s.Set))
	for i, sc := range s.Set {
		setCol[i] = -1
		for k, c := range columns {
			if strings.EqualFold(c, sc.Column) {
				setCol[i] = k
			}
		}
		if setCol[i] < 0 {
			setCol[i] = len(columns)
			columns = append(columns, sc.Column)
		}
	}
	rowsSent := 0
	insert := func(rows [][]query.Expression) (int64, error) {
		if len(rows) == 0 {
			return 0, nil
		}
		// Warnings name the file's row, not the batch's.
		catalog.SetWarningRowOffset(rowsSent)
		rowsSent += len(rows)
		ins := &query.InsertStmt{Table: s.Table, Columns: columns, Values: rows, Partitions: s.Partitions}
		switch {
		case s.Replace:
			ins.ConflictAction = query.ConflictReplace
		case s.Ignore || s.Local:
			ins.ConflictAction = query.ConflictIgnore
		}
		res, err := db.execute(ctx, "", ins, nil)
		return res.RowsAffected, err
	}
	var total int64
	var batch [][]query.Expression
	reader := newLoadDataReader(src, s)
	for line := 0; ; line++ {
		fields, ok, err := reader.next()
		if err != nil {
			return Result{}, err
		}
		if !ok {
			break
		}
		if line < s.IgnoreRows {
			continue
		}
		row := make([]query.Expression, len(columns))
		for i := range row {
			row[i] = &query.DefaultExpr{}
		}
		vars := map[string]interface{}{}
		for i := range targets {
			var v interface{}
			if i < len(fields) {
				v = fields[i]
			} else if fieldCol[i] >= 0 {
				continue // missing field: the column's default
			}
			if fieldCol[i] >= 0 {
				row[fieldCol[i]] = catalog.RoutineValueLiteral(v)
			} else {
				vars[strings.ToLower(targets[i])] = v
			}
		}
		for i, sc := range s.Set {
			values := make(map[string]query.Expression, len(vars)+len(columns))
			for name, v := range vars {
				values[name] = catalog.RoutineValueLiteral(v)
			}
			for k, c := range columns {
				if _, isDefault := row[k].(*query.DefaultExpr); !isDefault {
					values[strings.ToLower(c)] = row[k]
				}
			}
			expr, _ := catalog.SubstituteIdentifiers(sc.Value, values)
			row[setCol[i]] = expr
		}
		batch = append(batch, row)
		if len(batch) >= loadDataBatchRows {
			n, err := insert(batch)
			if err != nil {
				return Result{}, fmt.Errorf("%w (LOAD DATA, around line %d)", err, line+1)
			}
			total += n
			batch = nil
		}
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
	}
	n, err := insert(batch)
	if err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: total + n}, nil
}

// loadDataReader splits LOAD DATA content into rows of fields. The input
// streams through data, a window refilled from src: a row that runs into
// the window's end before the input's (short) is parsed again once more
// input is read, so a terminator or an escape split across reads is never
// misread.
type loadDataReader struct {
	src                                io.Reader
	eof                                bool
	short                              bool
	data                               []byte
	pos                                int
	fieldTerm, lineTerm, lineStart     []byte
	enclose, escape                    byte
	hasEnclose, hasEscape, optEnclosed bool
	// plainSpecial and enclosedSpecial are the bytes field stops at outside
	// and inside an enclosure.
	plainSpecial, enclosedSpecial string
}

func newLoadDataReader(src io.Reader, s *query.LoadDataStmt) *loadDataReader {
	r := &loadDataReader{src: src, fieldTerm: []byte(s.FieldsTerm), lineTerm: []byte(s.LinesTerm),
		lineStart: []byte(s.LinesStart), optEnclosed: s.OptEnclose}
	if s.Enclosed != "" {
		r.enclose, r.hasEnclose = s.Enclosed[0], true
	}
	if s.Escaped != "" {
		r.escape, r.hasEscape = s.Escaped[0], true
	}
	var plain, encl []byte
	for _, term := range [][]byte{r.fieldTerm, r.lineTerm} {
		if len(term) > 0 {
			plain = append(plain, term[0])
		}
	}
	if r.hasEscape {
		plain = append(plain, r.escape)
		encl = append(encl, r.escape)
	}
	if r.hasEnclose {
		encl = append(encl, r.enclose)
	}
	r.plainSpecial, r.enclosedSpecial = string(plain), string(encl)
	return r
}

// next returns the next row's fields: a string, or nil for NULL.
func (r *loadDataReader) next() ([]interface{}, bool, error) {
	for {
		start := r.pos
		r.short = false
		fields, ok := r.row()
		if !r.short {
			return fields, ok, nil
		}
		r.pos = start
		if err := r.fill(); err != nil {
			return nil, false, err
		}
	}
}

// fill drops the parsed bytes and reads more input, growing the window
// when one row fills it.
func (r *loadDataReader) fill() error {
	if r.pos > 0 {
		r.data = append(r.data[:0], r.data[r.pos:]...)
		r.pos = 0
	}
	if need := len(r.data) + loadDataReadChunk; cap(r.data) < need {
		if grow := 2 * cap(r.data); grow > need {
			need = grow
		}
		grown := make([]byte, len(r.data), need)
		copy(grown, r.data)
		r.data = grown
	}
	n, err := io.ReadFull(r.src, r.data[len(r.data):cap(r.data)])
	r.data = r.data[:len(r.data)+n]
	switch err {
	case nil:
		return nil
	case io.EOF, io.ErrUnexpectedEOF:
		r.eof = true
		return nil
	}
	return err
}

// more reports whether input past the window's end may follow, marking
// the row short.
func (r *loadDataReader) more() bool {
	if r.eof {
		return false
	}
	r.short = true
	return true
}

func (r *loadDataReader) row() ([]interface{}, bool) {
	if r.pos >= len(r.data) {
		r.more()
		return nil, false
	}
	if len(r.lineStart) > 0 {
		// Skip to the prefix; a line without it is skipped whole.
		for {
			idx := bytes.Index(r.data[r.pos:], r.lineStart)
			if idx < 0 {
				if r.more() {
					return nil, false
				}
				r.pos = len(r.data)
				return nil, false
			}
			lineEnd := bytes.Index(r.data[r.pos:], r.lineTerm)
			if lineEnd >= 0 && lineEnd < idx {
				r.pos += lineEnd + len(r.lineTerm)
				continue
			}
			r.pos += idx + len(r.lineStart)
			break
		}
	}
	var fields []interface{}
	for {
		v, end := r.field()
		if r.short {
			return nil, false
		}
		fields = append(fields, v)
		switch end {
		case endField:
			continue
		default: // endLine, endData
			return fields, true
		}
	}
}

const (
	endField = iota
	endLine
	endData
)

// at reports whether term starts at pos; a window ending inside a
// possible term marks the row short.
func (r *loadDataReader) at(term []byte) bool {
	if len(term) == 0 {
		return false
	}
	rest := r.data[r.pos:]
	if len(rest) < len(term) {
		if bytes.HasPrefix(term, rest) {
			r.more()
		}
		return false
	}
	return bytes.HasPrefix(rest, term)
}

// field reads one field and the terminator that ended it.
func (r *loadDataReader) field() (interface{}, int) {
	var buf []byte
	enclosed := false
	if r.hasEnclose && r.pos < len(r.data) && r.data[r.pos] == r.enclose {
		enclosed = true
		r.pos++
	}
	raw := true // only an unenclosed \N is NULL
	for r.pos < len(r.data) {
		// A run of bytes that start no terminator, escape or enclosure is
		// copied at once.
		special := r.plainSpecial
		if enclosed {
			special = r.enclosedSpecial
		}
		if j := bytes.IndexAny(r.data[r.pos:], special); j != 0 {
			if j < 0 {
				j = len(r.data) - r.pos
			}
			buf = append(buf, r.data[r.pos:r.pos+j]...)
			r.pos += j
			continue
		}
		c := r.data[r.pos]
		if enclosed {
			if c == r.enclose {
				if r.pos+1 >= len(r.data) && r.more() {
					return nil, endData
				}
				if r.pos+1 < len(r.data) && r.data[r.pos+1] == r.enclose {
					buf = append(buf, c) // doubled enclosure: one character
					r.pos += 2
					continue
				}
				r.pos++
				enclosed = false
				raw = false
				// After the closing character comes a terminator.
				continue
			}
		} else {
			if r.at(r.fieldTerm) {
				r.pos += len(r.fieldTerm)
				return r.value(buf, raw), endField
			}
			if r.at(r.lineTerm) {
				r.pos += len(r.lineTerm)
				return r.value(buf, raw), endLine
			}
			if r.short {
				return nil, endData
			}
		}
		if r.hasEscape && c == r.escape && r.pos+1 >= len(r.data) && r.more() {
			return nil, endData
		}
		if r.hasEscape && c == r.escape && r.pos+1 < len(r.data) {
			next := r.data[r.pos+1]
			r.pos += 2
			switch next {
			case '0':
				buf = append(buf, 0)
			case 'b':
				buf = append(buf, '\b')
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case 't':
				buf = append(buf, '\t')
			case 'Z':
				buf = append(buf, 0x1a)
			case 'N':
				if raw && len(buf) == 0 && !enclosed {
					buf = nil
					// \N alone is NULL: read to the terminator.
					if r.at(r.fieldTerm) {
						r.pos += len(r.fieldTerm)
						return nil, endField
					}
					if r.at(r.lineTerm) {
						r.pos += len(r.lineTerm)
						return nil, endLine
					}
					if r.short {
						return nil, endData
					}
					if r.pos >= len(r.data) {
						if r.more() {
							return nil, endData
						}
						return nil, endData
					}
				}
				buf = append(buf, 'N')
			default:
				buf = append(buf, next)
			}
			continue
		}
		buf = append(buf, c)
		r.pos++
	}
	if r.more() {
		return nil, endData
	}
	return r.value(buf, raw), endData
}

// value is a field's value: with ESCAPED BY ” an unenclosed NULL word is
// NULL, as in MySQL.
func (r *loadDataReader) value(buf []byte, raw bool) interface{} {
	if raw && !r.hasEscape && string(buf) == "NULL" {
		return nil
	}
	return string(buf)
}
