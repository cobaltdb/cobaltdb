package btree

import (
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// The paged-tree registry. A database whose trees are all paged keeps one
// more paged tree, named by the meta page's RegistryID, listing the header
// page of every paged tree created in it. On open the engine frees the
// pages of registered trees the catalog no longer references (dropped
// tables and indexes, temporary tables, trees of DDL that failed), so it
// never has to walk the live trees to find unused pages.

var registries sync.Map // *storage.BufferPool -> *BTree

// SetTreeRegistry makes reg the registry of the paged trees NewBTree
// creates in pool (nil removes it).
func SetTreeRegistry(pool *storage.BufferPool, reg *BTree) {
	if reg == nil {
		registries.Delete(pool)
		return
	}
	registries.Store(pool, reg)
}

func registryKey(header uint32) []byte {
	var k [4]byte
	binary.BigEndian.PutUint32(k[:], header)
	return k[:]
}

// registerTree adds a new paged tree to its pool's registry.
func registerTree(pool *storage.BufferPool, header uint32) error {
	v, ok := registries.Load(pool)
	if !ok {
		return nil
	}
	return v.(*BTree).Put(registryKey(header), []byte{1})
}

// RegisterTree adds an existing paged tree (one created before the
// registry was set) to the registry.
func (t *BTree) RegisterTree(tree *BTree) error {
	if tree == nil || tree.paged == nil {
		return nil
	}
	return t.Put(registryKey(tree.rootPageID), []byte{1})
}

// RegisterHeader adds the paged tree whose header page is id.
func (t *BTree) RegisterHeader(id uint32) error {
	return t.Put(registryKey(id), []byte{1})
}

// RegisteredTrees returns the header pages the registry lists.
func (t *BTree) RegisteredTrees() ([]uint32, error) {
	keys, ok, err := t.KeysInRange(nil, nil, -1)
	if err != nil || !ok {
		return nil, err
	}
	out := make([]uint32, 0, len(keys))
	for _, k := range keys {
		if len(k) != 4 {
			return nil, fmt.Errorf("btree: registry key of %d bytes", len(k))
		}
		out = append(out, binary.BigEndian.Uint32([]byte(k)))
	}
	return out, nil
}

// UnregisterTree removes a tree from the registry.
func (t *BTree) UnregisterTree(header uint32) error {
	err := t.Delete(registryKey(header))
	if err == ErrKeyNotFound {
		return nil
	}
	return err
}

// FreeTree returns every page of the paged tree whose header is header to
// the pool's free list. The tree must be unreachable.
func FreeTree(pool *storage.BufferPool, header uint32) error {
	p, err := openPagedTree(pool, header)
	if err != nil {
		return err
	}
	ids, err := p.PageIDs()
	if err != nil {
		return err
	}
	defer storage.HoldPageWrites()()
	for _, id := range ids {
		if err := pool.FreePage(id); err != nil {
			return err
		}
	}
	return nil
}

// NewPrivateBTree creates a paged tree in pool for one transaction's
// scratch data (a large transaction's spilled writes): registered, so a
// crash leaves it to be freed on open, and unseen by the write observer.
// DiscardTree frees it. It fails when trees are not paged.
func NewPrivateBTree(pool *storage.BufferPool) (*BTree, error) {
	if !pagedTrees.Load() || pool == nil {
		return nil, fmt.Errorf("btree: private trees need paged trees")
	}
	t, err := NewBTree(pool)
	if err != nil {
		return nil, err
	}
	t.private = true
	return t, nil
}

// DiscardTree frees every page of a private tree and removes it from the
// registry; t must not be used afterwards.
func DiscardTree(t *BTree) error {
	if t == nil || t.paged == nil {
		return nil
	}
	if v, ok := registries.Load(t.pool); ok {
		if err := v.(*BTree).UnregisterTree(t.rootPageID); err != nil {
			return err
		}
	}
	return FreeTree(t.pool, t.rootPageID)
}

// Pool returns the buffer pool the tree's pages live in.
func (t *BTree) Pool() *storage.BufferPool { return t.pool }
