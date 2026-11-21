package engine

import (
	"bytes"
	"context"
	"fmt"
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

// maxLoadDataBytes bounds a LOAD DATA file held in memory.
const maxLoadDataBytes = 1 << 30

type loadDataContentKey struct{}

// WithLoadDataContent attaches the content a client sent for LOAD DATA
// LOCAL INFILE to ctx.
func WithLoadDataContent(ctx context.Context, data []byte) context.Context {
	return context.WithValue(ctx, loadDataContentKey{}, data)
}

// errLoadDataFilePriv is MySQL's 1290 for a server file outside the
// allowed directories.
var errLoadDataFilePriv = fmt.Errorf("The MySQL server is running with the --secure-file-priv option so it cannot execute this statement") //nolint:staticcheck // MySQL's message (1290)

func (db *DB) loadDataContent(ctx context.Context, s *query.LoadDataStmt) ([]byte, error) {
	if data, ok := ctx.Value(loadDataContentKey{}).([]byte); ok {
		return data, nil
	}
	if s.Local {
		if sessionFrom(ctx) != nil {
			// A protocol session reads LOCAL files from the client only.
			return nil, fmt.Errorf("LOAD DATA LOCAL INFILE: the client did not send the file")
		}
		return readLimitedFile(s.File)
	}
	path, err := db.allowedServerFile(s.File)
	if err != nil {
		return nil, err
	}
	return readLimitedFile(path)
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
		return path, nil
	}
	return "", errLoadDataFilePriv
}

func readLimitedFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("File '%s' not found", path) //nolint:staticcheck // MySQL's message (29)
	}
	if info.Size() > maxLoadDataBytes {
		return nil, fmt.Errorf("LOAD DATA file larger than %d bytes", maxLoadDataBytes)
	}
	return os.ReadFile(path) //nolint:gosec // path checked against the allowed directories or chosen by the embedding process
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
	data, err := db.loadDataContent(ctx, s)
	if err != nil {
		return Result{}, err
	}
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
	reader := newLoadDataReader(data, s)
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

// loadDataReader splits LOAD DATA content into rows of fields.
type loadDataReader struct {
	data                               []byte
	pos                                int
	fieldTerm, lineTerm, lineStart     []byte
	enclose, escape                    byte
	hasEnclose, hasEscape, optEnclosed bool
}

func newLoadDataReader(data []byte, s *query.LoadDataStmt) *loadDataReader {
	r := &loadDataReader{data: data, fieldTerm: []byte(s.FieldsTerm), lineTerm: []byte(s.LinesTerm),
		lineStart: []byte(s.LinesStart), optEnclosed: s.OptEnclose}
	if s.Enclosed != "" {
		r.enclose, r.hasEnclose = s.Enclosed[0], true
	}
	if s.Escaped != "" {
		r.escape, r.hasEscape = s.Escaped[0], true
	}
	return r
}

// next returns the next row's fields: a string, or nil for NULL.
func (r *loadDataReader) next() ([]interface{}, bool, error) {
	if r.pos >= len(r.data) {
		return nil, false, nil
	}
	if len(r.lineStart) > 0 {
		// Skip to the prefix; a line without it is skipped whole.
		for {
			idx := bytes.Index(r.data[r.pos:], r.lineStart)
			if idx < 0 {
				r.pos = len(r.data)
				return nil, false, nil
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
		fields = append(fields, v)
		switch end {
		case endField:
			continue
		default: // endLine, endData
			return fields, true, nil
		}
	}
}

const (
	endField = iota
	endLine
	endData
)

func (r *loadDataReader) at(term []byte) bool {
	return len(term) > 0 && bytes.HasPrefix(r.data[r.pos:], term)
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
		c := r.data[r.pos]
		if enclosed {
			if c == r.enclose {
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
					if r.pos >= len(r.data) {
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
