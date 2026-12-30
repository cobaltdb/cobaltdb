package storage

import (
	"encoding/binary"
	"fmt"
	"testing"
)

func TestRegressionF100(t *testing.T) {
	check := func(i int) (string, string) {
		current := NewMetaPage()
		current.PageCount = 10
		current.RegistryID = 2
		b := make([]byte, 40)
		current.Serialize(b)
		var out MetaPage
		if e := out.Deserialize(b); e != nil {
			t.Fatal(e)
		}
		want := uint32(2)
		if i > 0 {
			current.RegistryID = 0
			current.Serialize(b)
			if i != 2 {
				b = b[:36]
				binary.LittleEndian.PutUint32(b[32:36], metaPageChecksum(b))
			}
			if e := out.Deserialize(b); e != nil {
				t.Fatal(e)
			}
			want = 0
			if i == 3 {
				out.RegistryID = 3
				if e := out.Deserialize(b); e != nil {
					t.Fatal(e)
				}
			}
		}
		return fmt.Sprint(out.RegistryID), fmt.Sprint(want)
	}
	for i := 0; i < 4; i++ {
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
