package catalog

import (
	"encoding/binary"
	"errors"
	"runtime"
)

// rowValueLog holds what an ALTER TABLE's undo needs of each row it
// rewrote (DROP COLUMN's dropped value, MODIFY's old values): one entry
// per row key. Entries are packed into one buffer (uvarint key length,
// key, uvarint value length, value), about 40-60 bytes a row, until the
// buffer passes indexEntryMemBytes; then they move to a scratch tree
// (indexEntries.spill), so a 10M-row table's undo no longer holds 600 MB
// of heap until its transaction ends. An in-memory database keeps the
// buffer. Readers get the entries in an unspecified order (restoring a
// row does not depend on the others).
type rowValueLog struct {
	buf     []byte
	prefix  string // scratch file prefix; "" keeps every entry in memory
	spilled *indexEntries
	n       int // entries
}

func (c *Catalog) newRowValueLog() *rowValueLog {
	l := &rowValueLog{}
	if p := c.scratchPrefix.Load(); p != nil {
		l.prefix = *p
	}
	return l
}

var errRowValueLogCorrupt = errors.New("row value log is corrupt")

// add records val for the row key (both copied).
func (l *rowValueLog) add(key, val []byte) error {
	l.n++
	if l.spilled != nil {
		return l.spilled.add(append([]byte(nil), key...), append([]byte(nil), val...))
	}
	l.buf = binary.AppendUvarint(l.buf, uint64(len(key)))
	l.buf = append(l.buf, key...)
	l.buf = binary.AppendUvarint(l.buf, uint64(len(val)))
	l.buf = append(l.buf, val...)
	if limit := indexEntryMemBytes.Load(); l.prefix != "" && limit > 0 && int64(len(l.buf)) > limit {
		return l.spill()
	}
	return nil
}

// spill moves the buffered entries into a scratch tree, which takes every
// later one; a runtime cleanup frees it if the log is dropped unclosed.
func (l *rowValueLog) spill() error {
	e := &indexEntries{prefix: l.prefix}
	if err := e.spill(); err != nil {
		return err
	}
	l.spilled = e
	runtime.AddCleanup(l, func(e *indexEntries) { e.close() }, e)
	buf := l.buf
	l.buf = nil
	return eachPackedEntry(buf, func(key, val []byte) error {
		return e.add(append([]byte(nil), key...), append([]byte(nil), val...))
	})
}

// empty reports whether the log holds no entry.
func (l *rowValueLog) empty() bool { return l == nil || l.n == 0 }

// each calls fn with every entry; key and val are valid only during the
// call.
func (l *rowValueLog) each(fn func(key, val []byte) error) error {
	if l.spilled == nil {
		return eachPackedEntry(l.buf, fn)
	}
	r, err := l.spilled.reader()
	if err != nil {
		return err
	}
	defer r.close()
	for {
		e, ok, err := r.next()
		if err != nil || !ok {
			return err
		}
		if err := fn(e[0], e[1]); err != nil {
			return err
		}
	}
}

// close frees the scratch tree, if any.
func (l *rowValueLog) close() {
	if l != nil {
		l.spilled.close()
	}
}

func eachPackedEntry(buf []byte, fn func(key, val []byte) error) error {
	for off := 0; off < len(buf); {
		kl, w := binary.Uvarint(buf[off:])
		if w <= 0 || off+w+int(kl) > len(buf) {
			return errRowValueLogCorrupt
		}
		off += w
		key := buf[off : off+int(kl) : off+int(kl)]
		off += int(kl)
		vl, w := binary.Uvarint(buf[off:])
		if w <= 0 || off+w+int(vl) > len(buf) {
			return errRowValueLogCorrupt
		}
		off += w
		val := buf[off : off+int(vl) : off+int(vl)]
		off += int(vl)
		if err := fn(key, val); err != nil {
			return err
		}
	}
	return nil
}
