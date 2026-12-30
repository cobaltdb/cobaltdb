// Package cache provides query result caching for CobaltDB
package cache

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxCacheValueDepth = 64

// Entry represents a cached query result.
//
// Invariant: the payload fields (SQL, Args, Columns, Rows, TableDeps, Size,
// CreatedAt, Key) are immutable once an entry has been stored in the cache —
// Set() clones all caller-provided data before insertion and no cache code
// path mutates them afterwards. Get() relies on this to deep-clone results
// outside the cache lock. Only AccessedAt and HitCount are updated in place,
// always under the cache's exclusive lock.
type Entry struct {
	Key        string
	SQL        string
	Args       []interface{}
	Columns    []string
	Rows       [][]interface{}
	Size       int64
	CreatedAt  time.Time
	AccessedAt time.Time
	HitCount   int64
	TableDeps  []string // Tables this query depends on
}

// Config holds cache configuration
type Config struct {
	// MaxSize is the maximum cache size in bytes
	MaxSize int64
	// MaxEntries is the maximum number of cached entries (0 = unlimited)
	MaxEntries int
	// TTL is the default time-to-live for cache entries
	TTL time.Duration
	// CleanupInterval is how often to clean expired entries
	CleanupInterval time.Duration
	// Enabled enables/disables caching
	Enabled bool
}

// DefaultConfig returns default cache configuration
func DefaultConfig() *Config {
	return &Config{
		MaxSize:         64 * 1024 * 1024, // 64MB
		MaxEntries:      10000,
		TTL:             5 * time.Minute,
		CleanupInterval: 1 * time.Minute,
		Enabled:         true,
	}
}

// Cache manages query result caching
type Cache struct {
	config *Config

	// Cache storage
	mu      sync.RWMutex
	entries map[string]*Entry
	lruList *list.List // LRU eviction list
	elemMap map[string]*list.Element

	// Current size tracking
	currentSize int64

	// Metrics
	hits   uint64
	misses uint64
	evicts uint64

	// Cleanup
	stopCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	// Table dependency tracking for invalidation
	tableDeps map[string]map[string]struct{} // table -> set of query keys
	depMu     sync.RWMutex
}

// New creates a new query cache
func New(config *Config) *Cache {
	if config == nil {
		config = DefaultConfig()
	} else {
		config = normalizeConfig(config)
	}

	c := &Cache{
		config:    config,
		entries:   make(map[string]*Entry),
		lruList:   list.New(),
		elemMap:   make(map[string]*list.Element),
		tableDeps: make(map[string]map[string]struct{}),
		stopCh:    make(chan struct{}),
	}

	// Start cleanup goroutine
	if config.Enabled {
		c.wg.Add(1)
		go c.cleanupLoop()
	}

	return c
}

func normalizeConfig(config *Config) *Config {
	defaults := DefaultConfig()
	normalized := *config
	if normalized.MaxSize < 0 {
		normalized.MaxSize = defaults.MaxSize
	}
	if normalized.MaxEntries < 0 {
		normalized.MaxEntries = defaults.MaxEntries
	}
	if normalized.TTL < 0 {
		normalized.TTL = defaults.TTL
	}
	if normalized.CleanupInterval <= 0 {
		normalized.CleanupInterval = defaults.CleanupInterval
	}
	return &normalized
}

// Close shuts down the cache's background cleanup goroutine.
// Close is idempotent and safe to call from multiple goroutines; only the
// first call closes the stop channel, and every call waits for the cleanup
// goroutine to exit.
func (c *Cache) Close() {
	if c.config.Enabled {
		c.closeOnce.Do(func() { close(c.stopCh) })
		c.wg.Wait()
	}
}

// Get retrieves a cached result.
//
// Concurrency design: the lookup runs under RLock so concurrent hits do not
// serialize on the exclusive lock. Entry payload fields (SQL, Args, Columns,
// Rows, TableDeps, Size, CreatedAt, Key) are IMMUTABLE once the entry is
// stored — Set() clones all inputs before insertion and nothing mutates them
// afterwards — so it is safe to capture references under RLock and perform the
// expensive deep clone entirely outside the critical section. Only the LRU
// position and the AccessedAt/HitCount bookkeeping fields are mutable; those
// are updated under a short exclusive-lock window. TTL-expired entries are
// deleted via a separate short write-lock path.
func (c *Cache) Get(sql string, args []interface{}) (*Entry, bool) {
	if !c.config.Enabled {
		atomic.AddUint64(&c.misses, 1)
		return nil, false
	}
	if !cacheArgsWithinResourceLimits(args) {
		atomic.AddUint64(&c.misses, 1)
		return nil, false
	}

	key := generateKey(sql, args)

	// Read-locked lookup; capture references to the immutable payload.
	c.mu.RLock()
	entry, exists := c.entries[key]
	if !exists {
		c.mu.RUnlock()
		atomic.AddUint64(&c.misses, 1)
		return nil, false
	}
	expired := c.config.TTL > 0 && time.Since(entry.CreatedAt) > c.config.TTL
	var snapshot Entry
	if !expired {
		snapshot = Entry{
			Key:       entry.Key,
			SQL:       entry.SQL,
			Args:      entry.Args,
			Columns:   entry.Columns,
			Rows:      entry.Rows,
			Size:      entry.Size,
			CreatedAt: entry.CreatedAt,
			TableDeps: entry.TableDeps,
		}
	}
	c.mu.RUnlock()

	if expired {
		// Short exclusive-lock path just for the expiry deletion. Re-check the
		// map so we do not delete a fresh replacement inserted concurrently.
		c.mu.Lock()
		if current, ok := c.entries[key]; ok && current == entry {
			c.deleteLocked(key)
		}
		c.mu.Unlock()
		atomic.AddUint64(&c.misses, 1)
		return nil, false
	}

	// Short exclusive-lock window for LRU bookkeeping only (no payload copy).
	now := time.Now()
	c.mu.Lock()
	if current, ok := c.entries[key]; ok && current == entry {
		current.AccessedAt = now
		current.HitCount++
		snapshot.AccessedAt = now
		snapshot.HitCount = current.HitCount
		if elem, ok := c.elemMap[key]; ok {
			c.lruList.MoveToFront(elem)
		}
	}
	c.mu.Unlock()

	// Deep clone outside any lock; the referenced payload is immutable.
	entryCopy := cloneEntry(&snapshot)

	atomic.AddUint64(&c.hits, 1)
	return entryCopy, true
}

// Set stores a result in the cache
func (c *Cache) Set(sql string, args []interface{}, columns []string, rows [][]interface{}, tableDeps []string) {
	if !c.config.Enabled {
		return
	}

	if !cacheValuesWithinResourceLimits(args, rows) {
		return
	}

	key := generateKey(sql, args)

	// Calculate entry size
	size := estimateEntrySize(sql, args, columns, rows, tableDeps)

	// Check if entry is too large
	if c.config.MaxSize > 0 && size > c.config.MaxSize/10 { // Don't cache if > 10% of max size
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Remove old entry before capacity checks so replacing an existing key
	// does not evict an unrelated cached result.
	if oldEntry, exists := c.entries[key]; exists {
		if oldElem, ok := c.elemMap[key]; ok {
			c.lruList.Remove(oldElem)
			delete(c.elemMap, key)
		}
		delete(c.entries, key)
		atomic.AddInt64(&c.currentSize, -oldEntry.Size)
		c.untrackTableDeps(key, oldEntry.TableDeps)
	}

	// Make room if needed
	for c.config.MaxSize > 0 && atomic.LoadInt64(&c.currentSize)+size > c.config.MaxSize {
		if !c.evictLRU() {
			break // Can't evict anything
		}
	}

	entry := &Entry{
		Key:        key,
		SQL:        strings.Clone(sql),
		Args:       cloneValues(args),
		Columns:    cloneStrings(columns),
		Rows:       cloneRows(rows),
		Size:       size,
		CreatedAt:  time.Now(),
		AccessedAt: time.Now(),
		HitCount:   0,
		TableDeps:  cloneStrings(tableDeps),
	}

	// Check max entries limit
	for c.config.MaxEntries > 0 && len(c.entries) >= c.config.MaxEntries {
		if !c.evictLRU() {
			break
		}
	}

	// Add new entry
	c.entries[key] = entry
	elem := c.lruList.PushFront(entry)
	c.elemMap[key] = elem
	atomic.AddInt64(&c.currentSize, size)

	// Track table dependencies
	c.trackTableDeps(key, tableDeps)
}

func cacheValuesWithinResourceLimits(args []interface{}, rows [][]interface{}) bool {
	if !cacheArgsWithinResourceLimits(args) {
		return false
	}
	for _, row := range rows {
		for _, value := range row {
			if !cacheValueWithinDepth(value, 0) {
				return false
			}
		}
	}
	return true
}

func cacheArgsWithinResourceLimits(args []interface{}) bool {
	for _, arg := range args {
		if !cacheKeyValueSupported(arg, 0) {
			return false
		}
	}
	return true
}

// cacheKeyValueSupported excludes values whose fallback formatting loses identity.
func cacheKeyValueSupported(value interface{}, depth int) bool {
	if depth > maxCacheValueDepth {
		return false
	}
	switch typed := value.(type) {
	case nil, bool, string, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64, complex64, complex128, time.Time,
		[]byte, []string, []float64, map[string]string:
		return true
	case []interface{}:
		for _, nested := range typed {
			if !cacheKeyValueSupported(nested, depth+1) {
				return false
			}
		}
		return true
	case map[string]interface{}:
		for _, nested := range typed {
			if !cacheKeyValueSupported(nested, depth+1) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func cacheValueWithinDepth(value interface{}, depth int) bool {
	// The same supported types have an unambiguous key and an isolated clone.
	return cacheKeyValueSupported(value, depth)
}

// Delete removes an entry from the cache
func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteLocked(key)
}

func (c *Cache) deleteLocked(key string) {
	if entry, exists := c.entries[key]; exists {
		if elem, ok := c.elemMap[key]; ok {
			c.lruList.Remove(elem)
			delete(c.elemMap, key)
		}
		delete(c.entries, key)
		atomic.AddInt64(&c.currentSize, -entry.Size)

		// Remove table dependencies
		c.untrackTableDeps(key, entry.TableDeps)
	}
}

// InvalidateTable removes all entries that depend on a specific table
func (c *Cache) InvalidateTable(table string) {
	c.depMu.RLock()
	deps, exists := c.tableDeps[table]
	if !exists {
		c.depMu.RUnlock()
		return
	}

	// Copy keys to avoid deadlock
	keys := make([]string, 0, len(deps))
	for key := range deps {
		keys = append(keys, key)
	}
	c.depMu.RUnlock()

	// Delete all dependent entries
	for _, key := range keys {
		c.Delete(key)
	}
}

// InvalidateAll clears the entire cache
func (c *Cache) InvalidateAll() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.entries = make(map[string]*Entry)
	c.lruList.Init()
	c.elemMap = make(map[string]*list.Element)
	atomic.StoreInt64(&c.currentSize, 0)

	c.depMu.Lock()
	c.tableDeps = make(map[string]map[string]struct{})
	c.depMu.Unlock()
}

// Stats returns cache statistics
func (c *Cache) Stats() Stats {
	c.mu.RLock()
	entryCount := len(c.entries)
	c.mu.RUnlock()

	return Stats{
		Hits:        atomic.LoadUint64(&c.hits),
		Misses:      atomic.LoadUint64(&c.misses),
		Evictions:   atomic.LoadUint64(&c.evicts),
		EntryCount:  entryCount,
		CurrentSize: atomic.LoadInt64(&c.currentSize),
		MaxSize:     c.config.MaxSize,
		HitRate:     c.calculateHitRate(),
	}
}

// Stats holds cache statistics
type Stats struct {
	Hits        uint64  `json:"hits"`
	Misses      uint64  `json:"misses"`
	Evictions   uint64  `json:"evictions"`
	EntryCount  int     `json:"entry_count"`
	CurrentSize int64   `json:"current_size"`
	MaxSize     int64   `json:"max_size"`
	HitRate     float64 `json:"hit_rate"`
}

// evictLRU removes the least recently used entry.
// The caller must hold c.mu.
func (c *Cache) evictLRU() bool {
	elem := c.lruList.Back()
	if elem == nil {
		return false
	}

	entry, ok := elem.Value.(*Entry)
	if !ok {
		return false
	}

	c.lruList.Remove(elem)
	delete(c.elemMap, entry.Key)
	delete(c.entries, entry.Key)
	atomic.AddInt64(&c.currentSize, -entry.Size)
	atomic.AddUint64(&c.evicts, 1)

	// Remove table dependencies
	c.untrackTableDeps(entry.Key, entry.TableDeps)

	return true
}

// trackTableDeps tracks which tables a query depends on
func (c *Cache) trackTableDeps(key string, tables []string) {
	c.depMu.Lock()
	defer c.depMu.Unlock()

	for _, table := range tables {
		if _, exists := c.tableDeps[table]; !exists {
			c.tableDeps[table] = make(map[string]struct{})
		}
		c.tableDeps[table][key] = struct{}{}
	}
}

// untrackTableDeps removes table dependency tracking
func (c *Cache) untrackTableDeps(key string, tables []string) {
	c.depMu.Lock()
	defer c.depMu.Unlock()

	for _, table := range tables {
		if deps, exists := c.tableDeps[table]; exists {
			delete(deps, key)
			if len(deps) == 0 {
				delete(c.tableDeps, table)
			}
		}
	}
}

// cleanupLoop periodically cleans expired entries
func (c *Cache) cleanupLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.config.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.cleanupExpired()
		}
	}
}

// cleanupExpired removes expired entries
func (c *Cache) cleanupExpired() {
	now := time.Now()
	var toDelete []string

	c.mu.RLock()
	for key, entry := range c.entries {
		if c.config.TTL > 0 && now.Sub(entry.CreatedAt) > c.config.TTL {
			toDelete = append(toDelete, key)
		}
	}
	c.mu.RUnlock()

	for _, key := range toDelete {
		c.Delete(key)
	}
}

// calculateHitRate returns the cache hit rate
func (c *Cache) calculateHitRate() float64 {
	hits := atomic.LoadUint64(&c.hits)
	misses := atomic.LoadUint64(&c.misses)
	total := hits + misses

	if total == 0 {
		return 0.0
	}

	return float64(hits) / float64(total) * 100.0
}

func cloneEntry(entry *Entry) *Entry {
	if entry == nil {
		return nil
	}
	copy := *entry
	copy.Args = cloneValues(entry.Args)
	copy.Columns = cloneStrings(entry.Columns)
	copy.Rows = cloneRows(entry.Rows)
	copy.TableDeps = cloneStrings(entry.TableDeps)
	return &copy
}

func cloneStrings(values []string) []string {
	if values == nil {
		return nil
	}
	cloned := make([]string, len(values))
	copy(cloned, values)
	return cloned
}

func cloneValues(values []interface{}) []interface{} {
	if values == nil {
		return nil
	}
	cloned := make([]interface{}, len(values))
	for i, value := range values {
		cloned[i] = cloneValue(value)
	}
	return cloned
}

func cloneRows(rows [][]interface{}) [][]interface{} {
	if rows == nil {
		return nil
	}
	cloned := make([][]interface{}, len(rows))
	for i, row := range rows {
		cloned[i] = cloneValues(row)
	}
	return cloned
}

func cloneValue(value interface{}) interface{} {
	switch typed := value.(type) {
	case []float64:
		if typed == nil {
			return []float64(nil)
		}
		cloned := make([]float64, len(typed))
		copy(cloned, typed)
		return cloned
	case []byte:
		if typed == nil {
			return []byte(nil)
		}
		cloned := make([]byte, len(typed))
		copy(cloned, typed)
		return cloned
	case []interface{}:
		return cloneValues(typed)
	case []string:
		return cloneStrings(typed)
	case map[string]interface{}:
		if typed == nil {
			return map[string]interface{}(nil)
		}
		cloned := make(map[string]interface{}, len(typed))
		for key, mapValue := range typed {
			cloned[key] = cloneValue(mapValue)
		}
		return cloned
	case map[string]string:
		return cloneStringMap(typed)
	default:
		return typed
	}
}

func cloneStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

// sha256Pool recycles SHA256 hashers to avoid allocation per cache key.
var sha256Pool = sync.Pool{
	New: func() interface{} {
		return sha256.New()
	},
}

// generateKey creates a cache key from SQL and args.
// Uses a pooled hasher and stack buffers to minimize allocations.
func generateKey(sql string, args []interface{}) string {
	h := sha256Pool.Get().(hash.Hash)
	h.Reset()

	writeStringToHash(h, 'q', sql)
	for _, arg := range args {
		writeArgToHash(h, arg)
	}

	var sumBuf [32]byte
	sum := h.Sum(sumBuf[:0])
	sha256Pool.Put(h)

	var hexBuf [64]byte
	hex.Encode(hexBuf[:], sum)
	return string(hexBuf[:])
}

func writeArgToHash(h hash.Hash, v interface{}) {
	switch val := v.(type) {
	case nil:
		writeBytesToHash(h, 'n', nil)
	case string:
		writeStringToHash(h, 's', val)
	case []byte:
		if val == nil {
			writeBytesToHash(h, 'B', nil)
			return
		}
		writeBytesToHash(h, 'b', val)
	case int64:
		var buf [32]byte
		writeBytesToHash(h, 'l', strconv.AppendInt(buf[:0], val, 10))
	case int:
		var buf [32]byte
		writeBytesToHash(h, 'i', strconv.AppendInt(buf[:0], int64(val), 10))
	case float64:
		var buf [32]byte
		writeBytesToHash(h, 'f', strconv.AppendFloat(buf[:0], val, 'g', -1, 64))
	case bool:
		if val {
			writeBytesToHash(h, 'o', []byte{1})
			return
		}
		writeBytesToHash(h, 'o', []byte{0})
	case []string:
		if val == nil {
			writeHashHeader(h, 'N', 0)
			return
		}
		writeHashHeader(h, 'S', len(val))
		for _, nested := range val {
			writeArgToHash(h, nested)
		}
	case []interface{}:
		if val == nil {
			writeHashHeader(h, 'N', 1)
			return
		}
		writeHashHeader(h, 'A', len(val))
		for _, nested := range val {
			writeArgToHash(h, nested)
		}
	case []float64:
		if val == nil {
			writeHashHeader(h, 'N', 2)
			return
		}
		writeHashHeader(h, 'F', len(val))
		for _, nested := range val {
			writeArgToHash(h, nested)
		}
	case map[string]interface{}:
		if val == nil {
			writeHashHeader(h, 'N', 3)
			return
		}
		writeHashHeader(h, 'M', len(val))
		keys := make([]string, 0, len(val))
		for key := range val {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			writeArgToHash(h, key)
			writeArgToHash(h, val[key])
		}
	case map[string]string:
		if val == nil {
			writeHashHeader(h, 'N', 4)
			return
		}
		writeHashHeader(h, 'm', len(val))
		keys := make([]string, 0, len(val))
		for key := range val {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			writeArgToHash(h, key)
			writeArgToHash(h, val[key])
		}
	default:
		writeStringToHash(h, 't', fmt.Sprintf("%T", val))
		writeStringToHash(h, 'v', fmt.Sprint(val))
	}
}

func writeStringToHash(h hash.Hash, kind byte, value string) {
	writeHashHeader(h, kind, len(value))
	h.Write([]byte(value))
}

func writeBytesToHash(h hash.Hash, kind byte, value []byte) {
	writeHashHeader(h, kind, len(value))
	h.Write(value)
}

func writeHashHeader(h hash.Hash, kind byte, length int) {
	var header [9]byte
	header[0] = kind
	binary.BigEndian.PutUint64(header[1:], uint64(length)) // #nosec G115 -- length is a slice len(), always >= 0
	h.Write(header[:])
}

// estimateSize estimates the memory size of cached data
func estimateSize(columns []string, rows [][]interface{}) int64 {
	size := int64(0)

	// Column names
	for _, col := range columns {
		size += int64(len(col))
	}

	// Rows (rough estimate)
	for _, row := range rows {
		for _, val := range row {
			size += estimateValueSize(val)
		}
	}

	// Overhead for cache entry structure
	size += 256

	return size
}

func estimateEntrySize(sql string, args []interface{}, columns []string, rows [][]interface{}, tableDeps []string) int64 {
	size := estimateSize(columns, rows)
	size += int64(len(sql))
	for _, arg := range args {
		size += estimateValueSize(arg)
	}
	for _, table := range tableDeps {
		size += int64(len(table))
	}
	return size
}

func estimateValueSize(value interface{}) int64 {
	switch typed := value.(type) {
	case []float64:
		return int64(len(typed)) * 8
	case string:
		return int64(len(typed))
	case []byte:
		return int64(len(typed))
	case []interface{}:
		var size int64
		for _, nested := range typed {
			size += estimateValueSize(nested)
		}
		return size
	case []string:
		var size int64
		for _, nested := range typed {
			size += int64(len(nested))
		}
		return size
	case map[string]interface{}:
		var size int64
		for key, nested := range typed {
			size += int64(len(key)) + estimateValueSize(nested)
		}
		return size
	case map[string]string:
		var size int64
		for key, nested := range typed {
			size += int64(len(key) + len(nested))
		}
		return size
	case nil:
		return 8
	default:
		return 16
	}
}
