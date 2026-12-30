package binlog

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRegressionF109(t *testing.T) {
	check := func(i int) (string, string) {
		const physicalMax = 1<<24 - 1
		size := []int{8, physicalMax + 3, physicalMax, 0, physicalMax + 1}[i]
		seq := byte(7)
		if i == 4 {
			seq = 255
		}
		payload := bytes.Repeat([]byte{0x42}, size)
		var canonical bytes.Buffer
		left := payload
		s := seq
		for {
			n := len(left)
			if n > physicalMax {
				n = physicalMax
			}
			canonical.Write([]byte{byte(n), byte(n >> 8), byte(n >> 16), s})
			canonical.Write(left[:n])
			left = left[n:]
			if n < physicalMax {
				break
			}
			s++
		}
		var gotWire bytes.Buffer
		if e := writeMySQLPacket(&gotWire, seq, payload); e != nil {
			t.Fatal(e)
		}
		got, last, e := readMySQLPacket(bytes.NewReader(canonical.Bytes()))
		good := e == nil && last == s && bytes.Equal(got, payload) && bytes.Equal(gotWire.Bytes(), canonical.Bytes())
		fmt.Println("EXPECTED: message bytes", size, "ACTUAL:", len(got), "wire bytes", gotWire.Len(), "expected wire", canonical.Len())
		return fmt.Sprint(good), "true"
	}
	for i := 0; i < 5; i++ {
		got, want := check(i)
		fmt.Println("EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
