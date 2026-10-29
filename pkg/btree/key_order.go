package btree

import (
	"sort"
	"sync"
	"sync/atomic"
)

// keyOrder keeps a tree's keys (in memory or evicted) in sorted order, so
// a range Scan visits only the keys in its range. The key-value data lives
// in hash shards, and Scan used to walk every key of every shard and sort
// the matches: an index lookup for one value cost O(tree size).
//
// It is built on a tree's first lookup scan (BTree.enableSortedKeys) and
// kept up to date from then on, so trees that are only read whole (table
// trees) do not pay for it. Keys are held in sorted chunks of at most
// 2*keyOrderChunk keys; the chunks are in key order. Writers update it
// while holding the key's shard lock (lock order: shard, then keyOrder);
// readers take only its lock.
type keyOrder struct {
	on     atomic.Bool // maintained; set while every shard is locked
	mu     sync.RWMutex
	chunks [][]string
}

const keyOrderChunk = 512

// chunkFor returns the index of the first chunk whose last key is >= key,
// or len(o.chunks) when key is past every chunk. Callers hold o.mu.
func (o *keyOrder) chunkFor(key string) int {
	return sort.Search(len(o.chunks), func(i int) bool {
		c := o.chunks[i]
		return c[len(c)-1] >= key
	})
}

// insert adds key; adding a present key is a no-op.
func (o *keyOrder) insert(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.chunks) == 0 {
		o.chunks = [][]string{{key}}
		return
	}
	ci := o.chunkFor(key)
	if ci == len(o.chunks) {
		ci--
	}
	c := o.chunks[ci]
	pos := sort.SearchStrings(c, key)
	if pos < len(c) && c[pos] == key {
		return
	}
	c = append(c, "")
	copy(c[pos+1:], c[pos:])
	c[pos] = key
	if len(c) <= 2*keyOrderChunk {
		o.chunks[ci] = c
		return
	}
	left := append([]string(nil), c[:keyOrderChunk]...)
	right := append([]string(nil), c[keyOrderChunk:]...)
	o.chunks = append(o.chunks, nil)
	copy(o.chunks[ci+2:], o.chunks[ci+1:])
	o.chunks[ci] = left
	o.chunks[ci+1] = right
}

// remove deletes key if present.
func (o *keyOrder) remove(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	ci := o.chunkFor(key)
	if ci == len(o.chunks) {
		return
	}
	c := o.chunks[ci]
	pos := sort.SearchStrings(c, key)
	if pos == len(c) || c[pos] != key {
		return
	}
	copy(c[pos:], c[pos+1:])
	c[len(c)-1] = ""
	c = c[:len(c)-1]
	if len(c) > 0 {
		o.chunks[ci] = c
		return
	}
	copy(o.chunks[ci:], o.chunks[ci+1:])
	o.chunks[len(o.chunks)-1] = nil
	o.chunks = o.chunks[:len(o.chunks)-1]
}

// reset replaces the contents with keys (any order, no duplicates).
func (o *keyOrder) reset(keys []string) {
	sort.Strings(keys)
	var chunks [][]string
	for len(keys) > 0 {
		n := keyOrderChunk
		if n > len(keys) {
			n = len(keys)
		}
		chunks = append(chunks, keys[:n:n])
		keys = keys[n:]
	}
	o.mu.Lock()
	o.chunks = chunks
	o.mu.Unlock()
}

// rangeKeys returns the keys k with start <= k <= end in order; a nil
// bound is open. It gives up (ok false) once more than limit keys match.
func (o *keyOrder) rangeKeys(start, end []byte, limit int) (keys []string, ok bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	ci, pos := 0, 0
	if start != nil {
		s := string(start)
		ci = o.chunkFor(s)
		if ci < len(o.chunks) {
			pos = sort.SearchStrings(o.chunks[ci], s)
		}
	}
	endStr := string(end)
	for ; ci < len(o.chunks); ci++ {
		for _, k := range o.chunks[ci][pos:] {
			if end != nil && k > endStr {
				return keys, true
			}
			if len(keys) == limit {
				return nil, false
			}
			keys = append(keys, k)
		}
		pos = 0
	}
	return keys, true
}

// page returns up to n keys after (or, desc, before) the key from, in that
// direction; from == "" starts at the first (or last) key.
func (o *keyOrder) page(from string, n int, desc bool) []string {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]string, 0, n)
	if len(o.chunks) == 0 || n <= 0 {
		return out
	}
	if !desc {
		ci, pos := 0, 0
		if from != "" {
			ci = o.chunkFor(from)
			if ci == len(o.chunks) {
				return out
			}
			pos = sort.SearchStrings(o.chunks[ci], from)
			if pos < len(o.chunks[ci]) && o.chunks[ci][pos] == from {
				pos++
			}
		}
		for ; ci < len(o.chunks) && len(out) < n; ci, pos = ci+1, 0 {
			for c := o.chunks[ci]; pos < len(c) && len(out) < n; pos++ {
				out = append(out, c[pos])
			}
		}
		return out
	}
	ci := len(o.chunks) - 1
	pos := len(o.chunks[ci]) - 1
	if from != "" {
		ci = o.chunkFor(from)
		if ci == len(o.chunks) {
			ci = len(o.chunks) - 1
			pos = len(o.chunks[ci]) - 1
		} else {
			pos = sort.SearchStrings(o.chunks[ci], from) - 1 // keys < from
			if pos < 0 {
				ci--
				if ci >= 0 {
					pos = len(o.chunks[ci]) - 1
				}
			}
		}
	}
	for ; ci >= 0 && len(out) < n; ci-- {
		c := o.chunks[ci]
		if pos >= len(c) {
			pos = len(c) - 1
		}
		for ; pos >= 0 && len(out) < n; pos-- {
			out = append(out, c[pos])
		}
		if ci > 0 {
			pos = len(o.chunks[ci-1]) - 1
		}
	}
	return out
}
