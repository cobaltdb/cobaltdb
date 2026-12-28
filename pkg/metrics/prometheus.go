package metrics

import (
	"fmt"
	"net/http"
	"runtime"
	"sync"
	"time"
)

// PrometheusMetrics provides Prometheus-compatible metrics export
type PrometheusMetrics struct {
	startTime  time.Time
	memStatsMu sync.Mutex
	memStats   runtime.MemStats
	memStatsAt time.Time
}

const memStatsCacheTTL = time.Second

func (p *PrometheusMetrics) cachedMemStats() runtime.MemStats {
	p.memStatsMu.Lock()
	defer p.memStatsMu.Unlock()
	if p.memStatsAt.IsZero() || time.Since(p.memStatsAt) >= memStatsCacheTTL {
		runtime.ReadMemStats(&p.memStats)
		p.memStatsAt = time.Now()
	}
	return p.memStats
}

// StorageMetrics contains the storage counters exported by Prometheus.
type StorageMetrics struct {
	Capacity      int
	PageCount     int
	DirtyCount    int
	PinnedCount   int32
	FreeCount     int
	HitCount      uint64
	MissCount     uint64
	HitRatio      float64
	ReadCount     uint64
	WriteCount    uint64
	EvictionCount uint64
}

// QueryMetrics contains live query/write/error/cache counters exported by Prometheus.
type QueryMetrics struct {
	QueriesTotal       uint64
	WritesTotal        uint64
	ErrorsTotal        uint64
	SlowQueries        uint64
	CacheHits          uint64
	CacheMisses        uint64
	ActiveConns        int64
	SelectScans        uint64
	CoveringIndexScans uint64
	FTSIndexPrunes     uint64
	PartitionPrunes    uint64
}

// NewPrometheusMetrics creates a new Prometheus metrics exporter
func NewPrometheusMetrics() *PrometheusMetrics {
	return &PrometheusMetrics{
		startTime: time.Now(),
	}
}

// Handler returns an HTTP handler for Prometheus scraping
func (p *PrometheusMetrics) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

		// Write all metrics in Prometheus format
		p.writeTransactionMetrics(w)
		p.writeSystemMetrics(w)
		p.writeQueryMetrics(w)
		p.writeStorageMetrics(w)
	}
}

// writeTransactionMetrics writes transaction-related metrics
func (p *PrometheusMetrics) writeTransactionMetrics(w http.ResponseWriter) {
	txnStats := GetTransactionMetrics().GetStats()

	// Active transactions gauge
	fmt.Fprintf(w, "# HELP cobaltdb_transactions_active Number of active transactions\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_transactions_active gauge\n")
	fmt.Fprintf(w, "cobaltdb_transactions_active %d\n", txnStats.ActiveTxns)

	// Committed transactions counter
	fmt.Fprintf(w, "# HELP cobaltdb_transactions_committed_total Total number of committed transactions\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_transactions_committed_total counter\n")
	fmt.Fprintf(w, "cobaltdb_transactions_committed_total %d\n", txnStats.CommittedTxns)

	// Aborted transactions counter
	fmt.Fprintf(w, "# HELP cobaltdb_transactions_aborted_total Total number of aborted transactions\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_transactions_aborted_total counter\n")
	fmt.Fprintf(w, "cobaltdb_transactions_aborted_total %d\n", txnStats.AbortedTxns)

	// Deadlocks detected counter
	fmt.Fprintf(w, "# HELP cobaltdb_deadlocks_detected_total Total number of deadlocks detected\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_deadlocks_detected_total counter\n")
	fmt.Fprintf(w, "cobaltdb_deadlocks_detected_total %d\n", txnStats.DeadlocksDetected)

	// Lock timeouts counter
	fmt.Fprintf(w, "# HELP cobaltdb_lock_timeouts_total Total number of lock acquisition timeouts\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_lock_timeouts_total counter\n")
	fmt.Fprintf(w, "cobaltdb_lock_timeouts_total %d\n", txnStats.LockTimeouts)

	// Transaction timeouts counter
	fmt.Fprintf(w, "# HELP cobaltdb_transaction_timeouts_total Total number of transaction timeouts\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_transaction_timeouts_total counter\n")
	fmt.Fprintf(w, "cobaltdb_transaction_timeouts_total %d\n", txnStats.TxnTimeouts)

	// Long running transactions gauge
	fmt.Fprintf(w, "# HELP cobaltdb_transactions_long_running Number of long-running transactions (>1s)\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_transactions_long_running gauge\n")
	fmt.Fprintf(w, "cobaltdb_transactions_long_running %d\n", txnStats.LongRunningTxns)
}

// writeSystemMetrics writes system/runtime metrics
func (p *PrometheusMetrics) writeSystemMetrics(w http.ResponseWriter) {
	m := p.cachedMemStats()

	// Uptime
	fmt.Fprintf(w, "# HELP cobaltdb_uptime_seconds Time since server started\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_uptime_seconds counter\n")
	fmt.Fprintf(w, "cobaltdb_uptime_seconds %d\n", int64(time.Since(p.startTime).Seconds()))

	// Goroutines
	fmt.Fprintf(w, "# HELP cobaltdb_go_goroutines Number of goroutines\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_goroutines gauge\n")
	fmt.Fprintf(w, "cobaltdb_go_goroutines %d\n", runtime.NumGoroutine())

	// Memory metrics
	fmt.Fprintf(w, "# HELP cobaltdb_go_memstats_alloc_bytes Number of bytes allocated\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(w, "cobaltdb_go_memstats_alloc_bytes %d\n", m.Alloc)

	fmt.Fprintf(w, "# HELP cobaltdb_go_memstats_heap_alloc_bytes Number of heap bytes allocated\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_memstats_heap_alloc_bytes gauge\n")
	fmt.Fprintf(w, "cobaltdb_go_memstats_heap_alloc_bytes %d\n", m.HeapAlloc)

	fmt.Fprintf(w, "# HELP cobaltdb_go_memstats_heap_inuse_bytes Number of heap bytes in use\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_memstats_heap_inuse_bytes gauge\n")
	fmt.Fprintf(w, "cobaltdb_go_memstats_heap_inuse_bytes %d\n", m.HeapInuse)

	fmt.Fprintf(w, "# HELP cobaltdb_go_memstats_sys_bytes Number of bytes obtained from system\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_memstats_sys_bytes gauge\n")
	fmt.Fprintf(w, "cobaltdb_go_memstats_sys_bytes %d\n", m.Sys)

	// GC metrics
	fmt.Fprintf(w, "# HELP cobaltdb_go_gc_count_total Total number of GC cycles\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_gc_count_total counter\n")
	fmt.Fprintf(w, "cobaltdb_go_gc_count_total %d\n", m.NumGC)

	fmt.Fprintf(w, "# HELP cobaltdb_go_gc_pause_ns_total Total GC pause time in nanoseconds\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_go_gc_pause_ns_total counter\n")
	fmt.Fprintf(w, "cobaltdb_go_gc_pause_ns_total %d\n", m.PauseTotalNs)
}

// writeQueryMetrics writes query-related metrics
func (p *PrometheusMetrics) writeQueryMetrics(w http.ResponseWriter) {
	globalQueryMetrics.RLock()
	providers := make([]func() QueryMetrics, 0, len(globalQueryMetrics.providers))
	for _, fn := range globalQueryMetrics.providers {
		providers = append(providers, fn)
	}
	globalQueryMetrics.RUnlock()
	if len(providers) > 0 {
		var qm QueryMetrics
		for _, fn := range providers {
			cur := fn()
			qm.QueriesTotal += cur.QueriesTotal
			qm.WritesTotal += cur.WritesTotal
			qm.ErrorsTotal += cur.ErrorsTotal
			qm.CacheHits += cur.CacheHits
			qm.CacheMisses += cur.CacheMisses
			qm.ActiveConns += cur.ActiveConns
			qm.SelectScans += cur.SelectScans
			qm.CoveringIndexScans += cur.CoveringIndexScans
			qm.FTSIndexPrunes += cur.FTSIndexPrunes
			qm.PartitionPrunes += cur.PartitionPrunes
		}
		fmt.Fprintf(w, "# HELP cobaltdb_queries_total Total number of queries executed\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_queries_total counter\n")
		fmt.Fprintf(w, "cobaltdb_queries_total %d\n", qm.QueriesTotal)

		fmt.Fprintf(w, "# HELP cobaltdb_writes_total Total number of write statements executed\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_writes_total counter\n")
		fmt.Fprintf(w, "cobaltdb_writes_total %d\n", qm.WritesTotal)

		fmt.Fprintf(w, "# HELP cobaltdb_query_errors_total Total number of query errors\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_query_errors_total counter\n")
		fmt.Fprintf(w, "cobaltdb_query_errors_total %d\n", qm.ErrorsTotal)

		fmt.Fprintf(w, "# HELP cobaltdb_query_cache_hits_total Total number of query cache hits\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_query_cache_hits_total counter\n")
		fmt.Fprintf(w, "cobaltdb_query_cache_hits_total %d\n", qm.CacheHits)

		fmt.Fprintf(w, "# HELP cobaltdb_query_cache_misses_total Total number of query cache misses\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_query_cache_misses_total counter\n")
		fmt.Fprintf(w, "cobaltdb_query_cache_misses_total %d\n", qm.CacheMisses)

		fmt.Fprintf(w, "# HELP cobaltdb_connections_active Number of active database connections\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_connections_active gauge\n")
		fmt.Fprintf(w, "cobaltdb_connections_active %d\n", qm.ActiveConns)

		fmt.Fprintf(w, "# HELP cobaltdb_select_scans_total Total number of full-table SELECT scans\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_select_scans_total counter\n")
		fmt.Fprintf(w, "cobaltdb_select_scans_total %d\n", qm.SelectScans)

		fmt.Fprintf(w, "# HELP cobaltdb_covering_index_scans_total Total number of covering index-only scans\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_covering_index_scans_total counter\n")
		fmt.Fprintf(w, "cobaltdb_covering_index_scans_total %d\n", qm.CoveringIndexScans)

		fmt.Fprintf(w, "# HELP cobaltdb_fts_index_prunes_total Total number of FULLTEXT queries pruned by live postings index\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_fts_index_prunes_total counter\n")
		fmt.Fprintf(w, "cobaltdb_fts_index_prunes_total %d\n", qm.FTSIndexPrunes)

		fmt.Fprintf(w, "# HELP cobaltdb_partition_prunes_total Total number of queries/DML scans pruned by partition pruning\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_partition_prunes_total counter\n")
		fmt.Fprintf(w, "cobaltdb_partition_prunes_total %d\n", qm.PartitionPrunes)
	}

	// Get slow query stats aggregated across all registered databases
	globalSlowQueryLog.RLock()
	logs := make([]*SlowQueryLog, 0, len(globalSlowQueryLog.logs))
	for _, sl := range globalSlowQueryLog.logs {
		logs = append(logs, sl)
	}
	globalSlowQueryLog.RUnlock()
	if len(logs) > 0 {
		var total uint64
		for _, sl := range logs {
			total += sl.totalLoggedQueries()
		}

		fmt.Fprintf(w, "# HELP cobaltdb_slow_queries_total Total number of slow queries\n")
		fmt.Fprintf(w, "# TYPE cobaltdb_slow_queries_total counter\n")
		fmt.Fprintf(w, "cobaltdb_slow_queries_total %d\n", total)
	}
}

// writeStorageMetrics writes storage-related metrics
func (p *PrometheusMetrics) writeStorageMetrics(w http.ResponseWriter) {
	stats := StorageMetrics{}
	globalStorageMetrics.RLock()
	providers := make([]func() StorageMetrics, 0, len(globalStorageMetrics.providers))
	for _, fn := range globalStorageMetrics.providers {
		providers = append(providers, fn)
	}
	globalStorageMetrics.RUnlock()
	if len(providers) == 1 {
		stats = providers[0]()
	} else if len(providers) > 1 {
		for _, fn := range providers {
			cur := fn()
			stats.PageCount += cur.PageCount
			stats.DirtyCount += cur.DirtyCount
			stats.PinnedCount += cur.PinnedCount
			stats.FreeCount += cur.FreeCount
			stats.HitCount += cur.HitCount
			stats.MissCount += cur.MissCount
			stats.ReadCount += cur.ReadCount
			stats.WriteCount += cur.WriteCount
			stats.EvictionCount += cur.EvictionCount
		}
		if total := stats.HitCount + stats.MissCount; total > 0 {
			stats.HitRatio = float64(stats.HitCount) / float64(total)
		}
	}

	fmt.Fprintf(w, "# HELP cobaltdb_storage_pages_total Total number of storage pages\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_pages_total gauge\n")
	fmt.Fprintf(w, "cobaltdb_storage_pages_total %d\n", stats.PageCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_pages_dirty Number of dirty pages\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_pages_dirty gauge\n")
	fmt.Fprintf(w, "cobaltdb_storage_pages_dirty %d\n", stats.DirtyCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_pages_pinned Number of pinned pages\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_pages_pinned gauge\n")
	fmt.Fprintf(w, "cobaltdb_storage_pages_pinned %d\n", stats.PinnedCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_pages_free Number of free buffer slots\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_pages_free gauge\n")
	fmt.Fprintf(w, "cobaltdb_storage_pages_free %d\n", stats.FreeCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_cache_hits_total Total buffer pool cache hits\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_cache_hits_total counter\n")
	fmt.Fprintf(w, "cobaltdb_storage_cache_hits_total %d\n", stats.HitCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_cache_misses_total Total buffer pool cache misses\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_cache_misses_total counter\n")
	fmt.Fprintf(w, "cobaltdb_storage_cache_misses_total %d\n", stats.MissCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_cache_hit_ratio Buffer pool cache hit ratio\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_cache_hit_ratio gauge\n")
	fmt.Fprintf(w, "cobaltdb_storage_cache_hit_ratio %.6f\n", stats.HitRatio)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_reads_total Total storage reads\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_reads_total counter\n")
	fmt.Fprintf(w, "cobaltdb_storage_reads_total %d\n", stats.ReadCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_writes_total Total storage writes\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_writes_total counter\n")
	fmt.Fprintf(w, "cobaltdb_storage_writes_total %d\n", stats.WriteCount)

	fmt.Fprintf(w, "# HELP cobaltdb_storage_evictions_total Total buffer pool evictions\n")
	fmt.Fprintf(w, "# TYPE cobaltdb_storage_evictions_total counter\n")
	fmt.Fprintf(w, "cobaltdb_storage_evictions_total %d\n", stats.EvictionCount)
}

// Global Prometheus metrics instance
var globalPrometheusMetrics = NewPrometheusMetrics()

var globalSlowQueryLog struct {
	sync.RWMutex
	logs       map[uint64]*SlowQueryLog
	latest     *SlowQueryLog
	generation uint64
}

var globalStorageMetrics struct {
	sync.RWMutex
	providers  map[uint64]func() StorageMetrics
	generation uint64
}

var globalQueryMetrics struct {
	sync.RWMutex
	providers  map[uint64]func() QueryMetrics
	generation uint64
}

// GetPrometheusHandler returns the global Prometheus metrics HTTP handler
func GetPrometheusHandler() http.HandlerFunc {
	return globalPrometheusMetrics.Handler()
}

// SlowQueryStats holds statistics about slow queries
type SlowQueryStats struct {
	TotalQueries   int
	CurrentEntries int
}

// RegisterSlowQueryLog exposes the engine slow query log to global metrics
// exporters. Multiple databases may register concurrently; metrics aggregate
// across all registered logs. Passing nil clears all registrations.
func RegisterSlowQueryLog(log *SlowQueryLog) func() {
	globalSlowQueryLog.Lock()
	defer globalSlowQueryLog.Unlock()
	if log == nil {
		globalSlowQueryLog.logs = nil
		globalSlowQueryLog.latest = nil
		return func() {}
	}
	globalSlowQueryLog.generation++
	generation := globalSlowQueryLog.generation
	if globalSlowQueryLog.logs == nil {
		globalSlowQueryLog.logs = make(map[uint64]*SlowQueryLog)
	}
	globalSlowQueryLog.logs[generation] = log
	globalSlowQueryLog.latest = log
	return func() {
		globalSlowQueryLog.Lock()
		defer globalSlowQueryLog.Unlock()
		delete(globalSlowQueryLog.logs, generation)
		if globalSlowQueryLog.latest == log {
			globalSlowQueryLog.latest = nil
			var maxGen uint64
			for id, candidate := range globalSlowQueryLog.logs {
				if id >= maxGen {
					maxGen = id
					globalSlowQueryLog.latest = candidate
				}
			}
		}
	}
}

// GetSlowQueryLog returns the most recently registered slow query log.
func GetSlowQueryLog() *SlowQueryLog {
	globalSlowQueryLog.RLock()
	defer globalSlowQueryLog.RUnlock()
	return globalSlowQueryLog.latest
}

// RegisterQueryMetricsProvider exposes live query/connection metrics from
// engine.DB's Collector to the Prometheus exporter. Multiple open databases
// are aggregated rather than overwriting one another. Passing nil clears all.
func RegisterQueryMetricsProvider(provider func() QueryMetrics) func() {
	globalQueryMetrics.Lock()
	defer globalQueryMetrics.Unlock()
	if provider == nil {
		globalQueryMetrics.providers = nil
		return func() {}
	}
	globalQueryMetrics.generation++
	generation := globalQueryMetrics.generation
	if globalQueryMetrics.providers == nil {
		globalQueryMetrics.providers = make(map[uint64]func() QueryMetrics)
	}
	globalQueryMetrics.providers[generation] = provider
	return func() {
		globalQueryMetrics.Lock()
		defer globalQueryMetrics.Unlock()
		delete(globalQueryMetrics.providers, generation)
	}
}

// RegisterStorageMetricsProvider exposes live storage metrics to global
// Prometheus exporters. Multiple open databases are aggregated rather than
// overwriting one another. Passing nil clears all registrations.
func RegisterStorageMetricsProvider(provider func() StorageMetrics) func() {
	globalStorageMetrics.Lock()
	defer globalStorageMetrics.Unlock()
	if provider == nil {
		globalStorageMetrics.providers = nil
		return func() {}
	}
	globalStorageMetrics.generation++
	generation := globalStorageMetrics.generation
	if globalStorageMetrics.providers == nil {
		globalStorageMetrics.providers = make(map[uint64]func() StorageMetrics)
	}
	globalStorageMetrics.providers[generation] = provider
	return func() {
		globalStorageMetrics.Lock()
		defer globalStorageMetrics.Unlock()
		delete(globalStorageMetrics.providers, generation)
	}
}
