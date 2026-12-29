package engine

import (
	"bufio"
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
	if db.options.CoreStorage.ReadOnly {
		return Result{}, fmt.Errorf("%w: SELECT ... INTO OUTFILE", ErrReadOnlyDatabase)
	}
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
	if out.Dump && len(rows.rows) > 1 {
		return Result{}, fmt.Errorf("Result consisted of more than one row") //nolint:staticcheck // MySQL's message (1172)
	}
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
	// O_EXCL: an existing file is refused, as MySQL never overwrites one.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640) // #nosec G304 G302 -- path checked against the allowed directories; group-readable like MySQL's outfiles
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return Result{}, fmt.Errorf("File '%s' already exists", out.File) //nolint:staticcheck // MySQL's message (1086)
		}
		return Result{}, fmt.Errorf("Can't create/write to file '%s'", out.File) //nolint:staticcheck // MySQL's message (1)
	}
	cleanupPartial := true
	defer func() {
		if cleanupPartial {
			_ = f.Close()
			_ = os.Remove(path)
		}
	}()

	bw := bufio.NewWriterSize(f, 64*1024)
	if out.Dump {
		for _, row := range rows.rows {
			for i, v := range row {
				if v != nil {
					if _, err := bw.WriteString(text(i, v)); err != nil {
						return Result{}, err
					}
				}
			}
		}
	} else {
		special := buildOutfileSpecialTable(&out.FileFormat)
		for _, row := range rows.rows {
			if _, err := bw.WriteString(out.LinesStart); err != nil {
				return Result{}, err
			}
			for i, v := range row {
				if i > 0 {
					if _, err := bw.WriteString(out.FieldsTerm); err != nil {
						return Result{}, err
					}
				}
				if err := writeOutfileField(bw, &out.FileFormat, &special, v, text(i, v)); err != nil {
					return Result{}, err
				}
			}
			if _, err := bw.WriteString(out.LinesTerm); err != nil {
				return Result{}, err
			}
		}
	}
	if err := bw.Flush(); err != nil {
		return Result{}, err
	}
	if err := f.Close(); err != nil {
		return Result{}, err
	}
	cleanupPartial = false
	return Result{RowsAffected: int64(len(rows.rows))}, nil
}

func buildOutfileSpecialTable(f *query.FileFormat) [256]bool {
	var special [256]bool
	if f.Escaped == "" {
		return special
	}
	special[f.Escaped[0]] = true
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
	return special
}

// writeOutfileField writes one value as INTO OUTFILE does: NULL as the
// escape character and N (or NULL without one), the escape character,
// the enclosure, NUL and (without an enclosure) the first character of
// the field and line terminators escaped, the value enclosed unless
// OPTIONALLY ENCLOSED and it is a number.
func writeOutfileField(bw *bufio.Writer, f *query.FileFormat, special *[256]bool, v interface{}, text string) error {
	if v == nil {
		if f.Escaped == "" {
			_, err := bw.WriteString("NULL")
			return err
		}
		_, err := bw.WriteString(f.Escaped + "N")
		return err
	}
	enclose := f.Enclosed != "" && !(f.OptEnclose && outfileNumber(v))
	if enclose {
		if _, err := bw.WriteString(f.Enclosed); err != nil {
			return err
		}
	}
	if f.Escaped == "" {
		if _, err := bw.WriteString(text); err != nil {
			return err
		}
	} else {
		esc := f.Escaped[0]
		for i := 0; i < len(text); i++ {
			c := text[i]
			switch {
			case c == 0:
				if err := bw.WriteByte(esc); err != nil {
					return err
				}
				if err := bw.WriteByte('0'); err != nil {
					return err
				}
			case special[c]:
				if err := bw.WriteByte(esc); err != nil {
					return err
				}
				if err := bw.WriteByte(c); err != nil {
					return err
				}
			default:
				if err := bw.WriteByte(c); err != nil {
					return err
				}
			}
		}
	}
	if enclose {
		if _, err := bw.WriteString(f.Enclosed); err != nil {
			return err
		}
	}
	return nil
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
