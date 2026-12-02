# Paged storage engine plan

Status (2026-12-02): phases 1-4 are done (paged trees are the default
and legacy databases convert on open), and so are phase 6 and most of
phase 5. Scans read paged trees a batch at a time; joins, GROUP BY,
DISTINCT, ORDER BY ... LIMIT, ranking windows, derived tables and derived
UNIONs work on batches; ORDER BY sorts, GROUP BY groups, derived UNIONs
and large transactions spill to scratch files; SELECT results stream to
MySQL clients; LOAD DATA and INSERT ... SELECT stream their input; the
details are in CHANGELOG.md's Unreleased section. Still to do: hash join
build sides and GROUP BY results returning every group are held in
memory, top-level UNION DISTINCT, INTERSECT and EXCEPT hold their
sides (UNION ALL streams), UPDATE and DELETE collect their rows when
they cannot write in chunks (triggers, changed key columns, foreign keys
to the table, ...), and the in-memory implementation is still in the
tree (pkg/btree's own tests use it).

## Problem

`btree.BTree` keeps every key and value of a tree in memory (256 hash
shards of Go maps) and persists a tree by serializing all of it into a
chain of pages on every flush. Consequences:

- A database needs RAM for all of its data (1M rows of ~150 bytes take
  ~500 MB of heap); opening a database reads and decodes every tree.
- Every checkpoint rewrites every changed tree in full; a tree is limited
  to ~4 GiB serialized.
- The buffer pool (`storage.BufferPool`, 4 MiB by default) only stages
  pages during a flush; it bounds nothing.

A database server has to keep its data on disk and use a bounded amount
of memory for caching it.

## Goal

Tables and indexes are B+trees of 4 KiB pages on disk. Memory use is the
buffer pool (a configurable number of pages) plus per-statement working
memory. Opening a database reads the meta page, the catalog tree and the
free list, not the data. A checkpoint writes the pages changed since the
previous one.

Non-goals for the first version: concurrent writers inside one tree
(trees take a tree-level latch), page compression and online
defragmentation.

## What stays

- The public method set of `btree.BTree` (Get/Put/Delete/PutBatch/
  DeleteBatch/Scan/KeysInRange/KeysPage/ForEachLocked/ScanUnordered/
  CopyUnordered/Size/Flush/RootPageID/PageIDs, snapshots, the write
  observer). The catalog, engine and replication keep using it.
- The WAL (logical, idempotent replay) and the rollback journal: the
  journal saves the original bytes of every page an epoch overwrites and
  rolls the file back to the epoch start (size included) after a crash.
  Pages may therefore reach the file at any time (eviction, the
  background flusher) without write-ahead ordering; a crash restores the
  last checkpoint image and the WAL replays the commits after it.
- `RootPageID()` stays stable for the life of a tree: it names the tree's
  header page, which points at the current root node.

## On-disk format

Header page (one per tree, `PageTypeLeaf` storage type, body):

    [magic u32 "CBPT"][version u16][flags u16][root u32][height u16]
    [pad u16][count u64][pageCount u64][crc u32]

Node pages (`PageTypeLeaf` / `PageTypeInternal`), after the 16-byte
storage header (CellCount, FreeStart, FreeEnd, RightPtr):

- RightPtr: the right sibling of a leaf; the rightmost child of an
  internal node.
- A slot array of u16 cell offsets grows from the start of the body, cell
  bodies grow from the end (slotted page). Slots are kept in key order.
- Leaf cell: `[flags u8][keyLen uvarint][valLen uvarint][payload]`.
  Internal cell: `[flags u8][child u32][keyLen uvarint][payload]` (the
  child holds keys below the cell's key).
- A payload (key, then value) larger than the inline limit (~1/4 of a
  page) keeps a prefix inline and the rest in a chain of overflow pages
  (`PageTypeOverflow`, `[next u32][len u16][bytes]`). Keys are compared
  by their inline prefix first and read in full only when it ties.
- Every header, node and overflow page sets the storage checksum flag
  (`storage.PageFlagChecksum` in the header's Flags byte): the buffer
  pool writes a CRC-32C of the page into its last 4 bytes when it writes
  the page and verifies it when it reads the page back
  (`ErrPageChecksum`). Trees leave those 4 bytes unused.

Free list: the meta page's `FreeListID` names a chain of
`PageTypeFreeList` pages listing free page IDs, written at checkpoints.
Old-format databases build it once by walking their trees.

## Concurrency

- Each tree has a `sync.RWMutex`: reads share it, writes take it alone.
  Iterators read a batch of entries under the read latch and re-seek by
  the last key for the next batch, so callers may write to the tree
  between batches.
- A process-wide checkpoint gate (`RWMutex`): tree mutations hold it
  shared; a checkpoint holds it exclusively while it writes the dirty
  pages and the free list and commits the journal, so the file holds a
  consistent image of every tree at that instant. The background flusher
  keeps the dirty set small, so the pause is short.

## Snapshots

The history layer stays: while a snapshot is open a write records the
value it replaces (the old cell is at hand during the write) in the
tree's history map, and snapshot reads resolve keys through it.

## Migration

`OpenBTree` reads the header page: the paged magic opens the tree as is;
the legacy formats (v1, v1c, v2) are read with the existing decoder and
rebuilt into a paged tree whose header reuses the old root page ID; the
old data and directory pages are freed. The rebuild goes through the
journal like any other write, so a crash during it leaves the old image.

## Phases

1. Node layer and tree operations (`pkg/btree/paged_*.go`): slotted
   pages, overflow chains, search, insert with splits, delete with
   merge/redistribution, ordered iteration, page CRCs. Tested in
   isolation against a map model (randomized, large values and keys,
   reopen).
2. `BTree` on paged trees behind a switch, both implementations passing
   the full suite; snapshots, write observer, PageIDs, counts.
3. Checkpoint gate, free list in the meta page, deferred frees of dropped
   trees, buffer pool size option (server flag and config key) with a
   sensible default.
4. Migration of legacy trees; crash-recovery differential tests;
   switch the default; remove the in-memory implementation.
5. Streaming scans in the executor (full scans and joins no longer
   materialize whole tables); benchmarks (sysbench, bulk insert, 10M+
   rows with a small buffer pool).
6. Bounded transaction memory. A transaction buffers its writes until
   COMMIT, so a large LOAD DATA, INSERT ... SELECT, UPDATE or DELETE
   held every row in memory several times over, and
   `MaxTransactionWriteBytes` (512 MiB) refused it past ~1.4M rows.
   Done: the pending-write maps hold positions (`pendingTreeWrites`),
   row lock escalation past 65,536 locks per lock space, INSERTs note an
   absent key on their write (`readAbsent`), the transaction manager
   reads writes and read versions from the catalog at COMMIT
   (`txn.WriteSource`, `txn.ReadSource`) instead of copies, reads are
   kept as signatures (`readSig`), and large commits leave no conflict
   versions behind. A 500,000 row INSERT ... SELECT held 687 MB before
   COMMIT, now 321 MB; an UPDATE 1.17 GB, now 497 MB.

   Next (6e), spilling: once a transaction's buffered writes pass a
   threshold, they move into a private paged tree of the database's own
   buffer pool (registered, so a crash leaves it to be freed on open),
   keyed by tree and key, holding each key's last value, index updates
   and flags; its index updates go into private index overlay trees. The
   read seam is `pendingTreeWrites` (get/has/all/keys/size): memory
   first, then the spilled tree. COMMIT applies the spilled writes in key
   order in batches and logs them through `WriteSource`; validation reads
   their flags from the tree. A statement rollback removes what the
   statement spilled (spilled keys are logged per statement); savepoints
   keep spilling off until released. Then `MaxTransactionWriteBytes`
   bounds memory, not transaction size.
