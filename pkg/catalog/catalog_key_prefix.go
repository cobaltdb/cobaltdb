package catalog

import (
	"errors"
	"regexp"
	"strconv"
	"strings"
)

// errIncorrectPrefixKey is MySQL's 1089 for a key prefix length on a
// column that takes none or longer than the column.
var errIncorrectPrefixKey = errors.New("Incorrect prefix key; the used key part isn't a string, the used length is longer than the key part, or the storage engine doesn't support unique prefix keys") //nolint:staticcheck // MySQL's message (1089)

var (
	sizedStringType = regexp.MustCompile(`^(?:NATIONAL\s+)?(VARCHAR|CHAR|NCHAR|NVARCHAR|CHARACTER VARYING|CHARACTER|VARBINARY|BINARY)\s*(?:\((\d+)\))?`)
	lobStringType   = regexp.MustCompile(`^(TINY|MEDIUM|LONG)?(TEXT|BLOB)\b`)
)

// keyPartOptions checks the prefix lengths of a key's parts (`c(10)`,
// kept in options as "(10)" or "(10) DESC") against the columns' declared
// types, as MySQL does: a prefix needs a string or binary column and may
// not exceed a CHAR/VARCHAR/BINARY/VARBINARY column's length (1089); one
// equal to it is the whole column, which MySQL shows without a prefix.
// Columns without a recorded declared type are left as written.
func keyPartOptions(table *TableDef, cols, options []string) ([]string, error) {
	if len(options) != len(cols) {
		return options, nil
	}
	out := options
	for i, opt := range options {
		if !strings.HasPrefix(opt, "(") {
			continue
		}
		end := strings.IndexByte(opt, ')')
		n, err := strconv.Atoi(opt[1:max(end, 1)])
		if end < 0 || err != nil {
			continue
		}
		ci := table.GetColumnIndex(cols[i])
		if ci < 0 {
			continue
		}
		declared := strings.ToUpper(strings.TrimSpace(table.Columns[ci].SQLType))
		if declared == "" {
			continue
		}
		if lobStringType.MatchString(declared) {
			continue
		}
		m := sizedStringType.FindStringSubmatch(declared)
		if m == nil {
			return nil, errIncorrectPrefixKey
		}
		length := 1
		if m[2] != "" {
			length, _ = strconv.Atoi(m[2])
		}
		if n > length {
			return nil, errIncorrectPrefixKey
		}
		if n == length {
			if &out[0] == &options[0] {
				out = append([]string(nil), options...)
			}
			out[i] = opt[end+1:]
		}
	}
	return out, nil
}
