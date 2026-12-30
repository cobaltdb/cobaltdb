package parallel

import "testing"

func TestChunkCapacityRegression(t *testing.T) {
	for _, name := range []string{"select", "group", "ordered", "aggregate"} {
		t.Run(name, func(t *testing.T) {
			rows := [][]byte{{1}, {2}}
			appended := make(chan struct{})
			visit := func(chunk [][]byte) {
				if &chunk[0] == &rows[0] {
					expanded := append(chunk, []byte{9})
					if expanded[1][0] != 9 {
						t.Error("append failed")
					}
					close(appended)
					return
				}
				<-appended
				if chunk[0][0] != 2 {
					t.Error("first worker overwrote second worker input")
				}
			}
			switch name {
			case "select":
				ParallelSelectRows(rows, 2, 1, func(c [][]byte) [][]any { visit(c); return nil })
			case "group":
				ParallelGroupBy(rows, 2, 1, func(c [][]byte) map[string][][]any { visit(c); return nil })
			case "ordered":
				ParallelGroupByOrdered(rows, 2, 1, func(c [][]byte) (map[string][][]any, []string) { visit(c); return nil, nil })
			case "aggregate":
				ParallelAggregate(rows, 2, 1, func(c [][]byte) []any { visit(c); return nil }, func([]any, []any) {})
			}
		})
	}
}
