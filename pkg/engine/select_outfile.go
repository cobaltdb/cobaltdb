package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SELECT ... INTO OUTFILE 'file' writes the result rows to a server file
// inside Options.Security.FDWAllowedDirs (MySQL's secure_file_priv; none
// configured refuses it, 1290), in LOAD DATA's format: fields and lines
// terminated, optionally enclosed, special characters escaped and NULL
// written as \N. INTO DUMPFILE writes one row's values as they are. An
// existing file is MySQL's 1086, never overwritten. It was a parse error.

func (db *DB) selectIntoOutfile(ctx context.Context, s *query.SelectStmt, args []interface{}) (Result, error) {
	out := s.Outfile
	path, err := db.allowedServerFile(out.File)
	if err != nil {
		return Result{}, err
	}
	cp := *s
	cp.Outfile = nil
	rows, err := db.query(ctx, "", &cp, args)
	if err != nil {
		return Result{}, err
	}
	defer rows.Close()
	// DECIMAL columns are written with their scale (1.50), as MySQL does.
	scales := outfileDecimalScales(rows.ColumnTypeHints())
	text := func(i int, v interface{}) string {
		t := outfileText(v)
		if i < len(scales) && scales[i] >= 0 && outfileNumber(v) {
			if d, ok := query.FormatDecimalText(t, scales[i]); ok {
				return d
			}
		}
		return t
	}
	var buf bytes.Buffer
	if out.Dump {
		if len(rows.rows) > 1 {
			return Result{}, fmt.Errorf("Result consisted of more than one row") //nolint:staticcheck // MySQL's message (1172)
		}
		for _, row := range rows.rows {
			for i, v := range row {
				if v != nil {
					buf.WriteString(text(i, v))
				}
			}
		}
	} else {
		for _, row := range rows.rows {
			buf.WriteString(out.LinesStart)
			for i, v := range row {
				if i > 0 {
					buf.WriteString(out.FieldsTerm)
				}
				writeOutfileField(&buf, &out.FileFormat, v, text(i, v))
			}
			buf.WriteString(out.LinesTerm)
		}
	}
	// O_EXCL: an existing file is refused, as MySQL never overwrites one.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640) //nolint:gosec // path checked against the allowed directories
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return Result{}, fmt.Errorf("File '%s' already exists", out.File) //nolint:staticcheck // MySQL's message (1086)
		}
		return Result{}, fmt.Errorf("Can't create/write to file '%s'", out.File) //nolint:staticcheck // MySQL's message (1)
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		return Result{}, err
	}
	if err := f.Close(); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: int64(len(rows.rows))}, nil
}

// writeOutfileField writes one value as INTO OUTFILE does: NULL as the
// escape character and N (or NULL without one), the escape character,
// the enclosure, NUL and (without an enclosure) the first character of
// the field and line terminators escaped, the value enclosed unless
// OPTIONALLY ENCLOSED and it is a number.
func writeOutfileField(buf *bytes.Buffer, f *query.FileFormat, v interface{}, text string) {
	if v == nil {
		if f.Escaped == "" {
			buf.WriteString("NULL")
		} else {
			buf.WriteString(f.Escaped + "N")
		}
		return
	}
	enclose := f.Enclosed != "" && !(f.OptEnclose && outfileNumber(v))
	if enclose {
		buf.WriteString(f.Enclosed)
	}
	if f.Escaped == "" {
		buf.WriteString(text)
	} else {
		esc := f.Escaped[0]
		special := map[byte]bool{esc: true}
		if f.Enclosed != "" {
			special[f.Enclosed[0]] = true
		} else {
			if f.FieldsTerm != "" {
				special[f.FieldsTerm[0]] = true
			}
			if f.LinesTerm != "" {
				special[f.LinesTerm[0]] = true
			}
		}
		for i := 0; i < len(text); i++ {
			c := text[i]
			switch {
			case c == 0:
				buf.WriteByte(esc)
				buf.WriteByte('0')
			case special[c]:
				buf.WriteByte(esc)
				buf.WriteByte(c)
			default:
				buf.WriteByte(c)
			}
		}
	}
	if enclose {
		buf.WriteString(f.Enclosed)
	}
}

// outfileText is a value's text in an output file.
func outfileText(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return query.MySQLDoubleText(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case fmt.Stringer:
		return x.String()
	}
	return fmt.Sprint(v)
}

func outfileNumber(v interface{}) bool {
	switch v.(type) {
	case int64, uint64, float64, int, bool, query.Decimal:
		return true
	}
	return false
}

// outfileDecimalScales is each result column's DECIMAL scale from its
// type hint ("DECIMAL(5,2)" is 2), -1 for other columns.
func outfileDecimalScales(hints []string) []int {
	out := make([]int, len(hints))
	for i, h := range hints {
		out[i] = -1
		upper := strings.ToUpper(h)
		if !strings.HasPrefix(upper, "DECIMAL(") {
			continue
		}
		if comma := strings.IndexByte(upper, ','); comma > 0 {
			if end := strings.IndexByte(upper[comma:], ')'); end > 0 {
				if n, err := strconv.Atoi(strings.TrimSpace(upper[comma+1 : comma+end])); err == nil {
					out[i] = n
				}
			}
		} else {
			out[i] = 0
		}
	}
	return out
}
