package catalog

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// TestRowSpoolReplaysInOrder: a rowSpool holds a small result in memory
// (no file), writes a larger one to its file, and holds the rows from the
// first value its codec does not take on, before the file is made or
// after; replay gives the rows in the order added.
func TestRowSpoolReplaysInOrder(t *testing.T) {
	type odd struct{ n int } // a value the sort codec does not write
	dir := t.TempDir()
	cases := []struct {
		rows, oddAt int // oddAt < 0: none
		file        bool
	}{
		{10, -1, false},
		{spoolMemRows - 1, -1, false},
		{spoolMemRows + 500, -1, true},
		{spoolMemRows + 500, 100, true},
		{spoolMemRows + 500, spoolMemRows + 7, true},
		{spoolMemRows + 500, 0, true},
	}
	for ci, c := range cases {
		opened := false
		s := &rowSpool{open: func() (*storage.ScratchFile, error) {
			opened = true
			return storage.CreateScratchFile(filepath.Join(dir, fmt.Sprintf("spool%d", ci)))
		}}
		var want []string
		var batch [][]interface{}
		for i := 0; i < c.rows; i++ {
			var v interface{} = fmt.Sprintf("s%d", i)
			if i == c.oddAt {
				v = odd{i}
			}
			row := []interface{}{int64(i), v, nil}
			want = append(want, fmt.Sprint(row))
			batch = append(batch, row)
			if len(batch) == 300 || i == c.rows-1 {
				if err := s.add([]string{"a", "b", "c"}, batch); err != nil {
					t.Fatal(err)
				}
				for _, r := range batch { // the rows are valid only during add
					r[0], r[1] = int64(-1), "gone"
				}
				batch = nil
			}
		}
		if opened != c.file {
			t.Errorf("case %d: file made %v, want %v", ci, opened, c.file)
		}
		var got []string
		err := s.replay(func(cols []string, rows [][]interface{}) error {
			if len(cols) != 3 {
				t.Fatalf("columns %v", cols)
			}
			for _, r := range rows {
				got = append(got, fmt.Sprint(r))
			}
			return nil
		})
		s.close()
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("case %d: %d rows replayed, want %d", ci, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("case %d: row %d is %s, want %s", ci, i, got[i], want[i])
			}
		}
	}
}
