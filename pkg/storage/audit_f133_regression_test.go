package storage

import (
	"errors"
	"fmt"
	"math"
	"testing"
)

func TestRegressionF133(t *testing.T) {
	check := func(i int) (bool, string) {
		size := []int64{PageSize*2 - 1, math.MaxInt64, math.MaxInt64 - (PageSize - 1), math.MaxInt64 - (PageSize - 1) + 1}[i]
		b := &regressionF133Backend{MemoryBackend: NewMemory(), size: size}
		cb, e := NewCompressedBackend(b, DefaultCompressionConfig())
		wantErr := i == 1 || i == 3
		if wantErr {
			return errors.Is(e, ErrInvalidSize), fmt.Sprintf("want invalid size got %v", e)
		}
		if e != nil {
			return false, fmt.Sprint(e)
		}
		want := int64(PageSize * 2)
		if i == 2 {
			want = size
		}
		return cb.Size() == want, fmt.Sprintf("want %d got %d", want, cb.Size())
	}
	for i := 0; i < 4; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}

type regressionF133Backend struct {
	*MemoryBackend
	size int64
}

func (b *regressionF133Backend) Size() int64 { return b.size }
