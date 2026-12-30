package engine

import "github.com/cobaltdb/cobaltdb/pkg/catalog"

// treeReader counts a statement as a reader of the catalog's trees: the
// pages of a table or index dropped while it runs are freed only after it
// ends, since it may still read the trees it looked up
// (catalog_dropped_tree_pages.go). Every statement path enters one:
//
//	defer db.enterTreeReader().leave()
type treeReader struct {
	c     *catalog.Catalog
	phase uint32
}

func (db *DB) enterTreeReader() treeReader {
	c := db.catalog
	if c == nil {
		return treeReader{}
	}
	return treeReader{c: c, phase: c.EnterTreeReader()}
}

func (r treeReader) leave() {
	if r.c != nil {
		r.c.ExitTreeReader(r.phase)
	}
}
