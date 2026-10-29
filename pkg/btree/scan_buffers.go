package btree

import (
	"runtime"
	"slices"
	"strings"
	"sync"
)

// A scan copies every value it returns (the iterator owns a snapshot) and
// returns the pairs in key order. Over the hash shards of a 200,000-row
// table that was 110 ms per full scan: 40 ms for 200,000 separate value
// allocations and 65 ms to sort. Values are now copied into shared blocks
// and large scans sort in parallel.

// valueArena copies values into shared blocks of arenaBlockSize bytes.
// Blocks are small so a caller that keeps one value retains little else.
type valueArena struct {
	block []byte
}

const (
	arenaBlockSize = 16 << 10
	arenaMaxValue  = 1 << 10 // larger values get their own allocation
)

// clone returns a private copy of v (nil stays nil). The copy's capacity
// equals its length, so appending to it never overwrites another value.
func (a *valueArena) clone(v []byte) []byte {
	if v == nil {
		return nil
	}
	n := len(v)
	if n == 0 {
		return []byte{}
	}
	if n > arenaMaxValue {
		return cloneBytes(v)
	}
	if len(a.block)+n > cap(a.block) {
		a.block = make([]byte, 0, arenaBlockSize)
	}
	start := len(a.block)
	a.block = append(a.block, v...)
	return a.block[start : start+n : start+n]
}

// parallelSortMin is the pair count from which sortPairs sorts in parallel.
const parallelSortMin = 32 << 10

func comparePairs(a, b kvPair) int { return strings.Compare(a.key, b.key) }

// sortPairs sorts pairs by key: large inputs as up to 8 runs sorted
// concurrently and then merged.
func sortPairs(pairs []kvPair) {
	runs := min(runtime.GOMAXPROCS(0), 8)
	if len(pairs) < parallelSortMin || runs < 2 {
		slices.SortFunc(pairs, comparePairs)
		return
	}
	bounds := make([]int, runs+1)
	for i := range bounds {
		bounds[i] = len(pairs) * i / runs
	}
	var wg sync.WaitGroup
	for i := 0; i < runs; i++ {
		wg.Add(1)
		go func(part []kvPair) {
			defer wg.Done()
			slices.SortFunc(part, comparePairs)
		}(pairs[bounds[i]:bounds[i+1]])
	}
	wg.Wait()

	// Merge adjacent runs pairwise until one is left, alternating between
	// pairs and buf.
	src, dst := pairs, make([]kvPair, len(pairs))
	for len(bounds) > 2 {
		next := []int{0}
		for i := 0; i+1 < len(bounds); i += 2 {
			lo := bounds[i]
			if i+2 >= len(bounds) { // odd run out: copy it over
				copy(dst[lo:bounds[i+1]], src[lo:bounds[i+1]])
				next = append(next, bounds[i+1])
				continue
			}
			mergePairs(dst[lo:bounds[i+2]], src[lo:bounds[i+1]], src[bounds[i+1]:bounds[i+2]])
			next = append(next, bounds[i+2])
		}
		bounds = next
		src, dst = dst, src
	}
	if &src[0] != &pairs[0] {
		copy(pairs, src)
	}
}

// mergePairs merges the sorted runs a and b into out (len(a)+len(b)).
func mergePairs(out, a, b []kvPair) {
	i, j, k := 0, 0, 0
	for i < len(a) && j < len(b) {
		if strings.Compare(b[j].key, a[i].key) < 0 {
			out[k] = b[j]
			j++
		} else {
			out[k] = a[i]
			i++
		}
		k++
	}
	k += copy(out[k:], a[i:])
	copy(out[k:], b[j:])
}
