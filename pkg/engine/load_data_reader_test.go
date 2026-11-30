package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// LOAD DATA content streams through a window refilled from the input
// (loadDataReader.fill): a terminator, an escape, a doubled enclosure or a
// line prefix split across two reads must parse as it does read whole.
func TestLoadDataReaderSplitsAcrossReads(t *testing.T) {
	cases := []struct {
		data string
		stmt query.LoadDataStmt
	}{
		{"a,b\nc,d\n", query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: ",", LinesTerm: "\n", Escaped: "\\"}}},
		{"a||b\r\nc||d\r\ne||\\N\r\n", query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: "||", LinesTerm: "\r\n", Escaped: "\\"}}},
		{`"x,y","say ""hi""",z` + "\n" + `"multi` + "\nline\",\\t\\0\\Z\\n,\\N\n",
			query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: ",", LinesTerm: "\n", Enclosed: `"`, Escaped: "\\"}}},
		{"skip\nxxxa,1\nnoprefix\nxxxb,2\nxxx", query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: ",", LinesTerm: "\n", LinesStart: "xxx", Escaped: "\\"}}},
		{"NULL,null,\\N\n1,2,3", query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: ",", LinesTerm: "\n"}}},
		{"tail\\", query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: ",", LinesTerm: "\n", Escaped: "\\"}}},
		{`"open`, query.LoadDataStmt{FileFormat: query.FileFormat{FieldsTerm: ",", LinesTerm: "\n", Enclosed: `"`, Escaped: "\\"}}},
	}
	parse := func(data string, s *query.LoadDataStmt, chunk int) string {
		defer func(old int) { loadDataReadChunk = old }(loadDataReadChunk)
		loadDataReadChunk = chunk
		r := newLoadDataReader(strings.NewReader(data), s)
		var out []string
		for {
			fields, ok, err := r.next()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			out = append(out, fmt.Sprintf("%q", fields))
		}
		return strings.Join(out, " | ")
	}
	for i, c := range cases {
		want := parse(c.data, &c.stmt, 1<<20)
		if want == "" {
			t.Fatalf("case %d parsed no rows", i)
		}
		for chunk := 1; chunk <= 9; chunk++ {
			if got := parse(c.data, &c.stmt, chunk); got != want {
				t.Errorf("case %d, reads of %d bytes:\n got  %s\n want %s", i, chunk, got, want)
			}
		}
	}
}
