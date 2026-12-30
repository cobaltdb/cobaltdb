package storage

import "testing"

func TestMemoryCapacityRegression(t *testing.T) {
	for _, truncate := range []bool{false, true} {
		m := NewMemoryWithLimit(10)
		if err := m.LoadFromData(make([]byte, 7)); err != nil {
			t.Fatal(err)
		}
		var err error
		if truncate {
			err = m.Truncate(10)
		} else {
			_, err = m.WriteAt([]byte{1}, 9)
		}
		if err != nil || m.Size() != 10 || cap(m.data) > 10 {
			t.Errorf("truncate=%t size=%d cap=%d err=%v", truncate, m.Size(), cap(m.data), err)
		}
		m.Close()
	}
}
